//! WASM guest-state facts as typed tables of the inspection envelope, and their text and JSON
//! projections.
//!
//! A guest's description of its state reports section names, fields with their types and row
//! counts. Guest state is always sensitive: every guest section field is encoded as sensitive, a
//! decoder refuses one that is not, and no projection ever carries a value of a guest section.

use std::num::NonZeroU64;

use error_stack::{Report, ResultExt as _};
use flatbuffers::{ForwardsUOffset, Vector, WIPOffset};
use meticulous::OptionExt as _;
use nervix_models::{
    BranchKeyFingerprint, CommandExecutionReference, SchemaField, WasmBranchStateInspection,
    WasmCheckpointCounts, WasmCheckpointState, WasmGuestStateDescription, WasmGuestStateField,
    WasmGuestStateRender, WasmGuestStateRenderStage, WasmGuestStateSection, WasmRecoveryCounts,
    WasmRecoveryInspection, WasmReplicaProgress, WasmSavedStateRejection, WasmStateBinding,
    WasmStateGeneration, WasmStateProgress, WasmStateRecoveryOutcome, WasmStateReset,
    WasmStateResetInspection, WasmStateResetPhase, WasmStateResetReadiness, WasmStateResetReason,
    WasmStateResetScope, WasmUnitStateInspection,
};
use serde::{Serialize, Serializer, ser::SerializeMap as _};

use crate::{
    SessionLimits,
    codec::{
        Decoder, EncodedUnion, Encoder, WireDecodeError, WireEncodeError, wire_enum, wire_size,
    },
    row::{decode_field, encode_field},
    wire,
};

wire_enum!(ALL_WASM_RESET_PHASES: WasmStateResetPhase => wire::WasmResetPhase {
    Publishing, Ready,
});
wire_enum!(ALL_WASM_RESET_REASONS: WasmStateResetReason => wire::WasmResetReason {
    Operator, Transaction, Guest, RejectedSnapshot,
});
wire_enum!(ALL_WASM_RESET_READINESS: WasmStateResetReadiness => wire::WasmResetReadiness {
    Resetting, AwaitingUsableExecution, Ready,
});
wire_enum!(ALL_WASM_SAVED_STATE_REJECTIONS: WasmSavedStateRejection => wire::WasmSavedStateRejection {
    SnapshotEnvelope, ApplicationState,
});
wire_enum!(ALL_WASM_RECOVERY_OUTCOMES: WasmStateRecoveryOutcome => wire::WasmRecoveryOutcome {
    Attempted, Recovered, Failed,
});
wire_enum!(ALL_WASM_GUEST_STATE_RENDER_STAGES: WasmGuestStateRenderStage => wire::WasmGuestStateRenderStage {
    ModuleCompilation, Instantiation, Initialization, SnapshotEnvelopeDecoding,
    ApplicationStateRestoration, StateRestore, StateDescription,
});

/// The encoded size one branch entry's own facts cannot exceed in the session schema without its
/// replicas: its table and vtable, a fingerprint table of 32 bytes, a checkpoint table with an
/// empty replica list, a recovery table with the longest command reference the vocabulary admits,
/// and alignment padding for each.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the session schema's WasmBranchStateFacts layout with a 32-byte fingerprint, a \
                  128-byte command reference, no replica and no description encodes within 512 \
                  bytes; the bound test pins it"
    )
)]
const MAX_ENCODED_ENTRY_BYTES: usize = 512;

/// The encoded size one replica's progress adds to a branch entry at most: its table, its place in
/// the replica list, the longest node name and alignment padding.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the session schema's WasmReplicaFacts layout with a 128-byte node name encodes \
                  within 160 bytes; the bound test pins it"
    )
)]
const MAX_ENCODED_REPLICA_BYTES: usize = 160;

/// The encoded size the facts of a branch entry cannot exceed in the session schema when its unit
/// has `replicas` assigned replicas. A guest-state description takes the room
/// [`encoded_wasm_branch_entry_bytes`] measures on top.
pub fn max_encoded_wasm_branch_entry_bytes(replicas: usize) -> usize {
    replicas
        .checked_mul(MAX_ENCODED_REPLICA_BYTES)
        .assured("a unit's replicas are distinct nodes of one cluster, so their facts fit usize")
        .checked_add(MAX_ENCODED_ENTRY_BYTES)
        .assured("a unit's replicas are distinct nodes of one cluster, so their facts fit usize")
}

/// A guest section's field is at depth 9 from the server frame root. The reply, record envelope,
/// branch record, entry, description, sections and section each add one level.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the session schema nests a guest section's RowField at table depth 9 in a \
                  branch record, which the codec's nesting check must use"
    )
)]
const GUEST_FIELD_DEPTH: usize = 9;

/// The session-encoded bytes `entry` takes on its own under `limits`, its description included.
///
/// An owner sums them against the byte budget of the coordinator's reply before it returns an
/// entry, and the coordinator charges the same measure for the entries it receives. Each record's
/// envelope and continuation are independently bounded by the session encoder.
pub fn encoded_wasm_branch_entry_bytes(
    entry: &WasmBranchStateInspection,
    limits: &SessionLimits,
) -> Result<usize, Report<WireEncodeError>> {
    let mut encoder = Encoder::new(limits.transfer_bytes(), limits);
    encode_entry(entry, &mut encoder)?;
    Ok(encoder.encoded_bytes())
}

fn invalid_reference(field: &'static str) -> WireDecodeError {
    WireDecodeError::InvalidValue {
        field,
        kind: "command execution reference",
    }
}

fn invalid_generation(field: &'static str) -> WireDecodeError {
    WireDecodeError::InvalidValue {
        field,
        kind: "nonzero WASM state generation",
    }
}

pub(super) fn encode_binding<'fbb>(
    binding: &WasmStateBinding,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmStateBinding<'fbb>>, Report<WireEncodeError>> {
    let resource = encoder.text("WasmStateBinding.resource", binding.resource.as_str())?;
    let file = encoder.text("WasmStateBinding.file", &binding.file)?;
    Ok(wire::WasmStateBinding::create(
        encoder.fbb(),
        &wire::WasmStateBindingArgs {
            resource: Some(resource),
            version: binding.version,
            file: Some(file),
        },
    ))
}

pub(super) fn decode_binding(
    decoder: Decoder<'_>,
    binding: wire::WasmStateBinding<'_>,
) -> Result<WasmStateBinding, Report<WireDecodeError>> {
    Ok(WasmStateBinding {
        resource: decoder.name("WasmStateBinding.resource", binding.resource())?,
        version: binding.version(),
        file: decoder.text("WasmStateBinding.file", binding.file())?,
    })
}

fn encode_scope(
    scope: &WasmStateResetScope,
    encoder: &mut Encoder<'_>,
) -> Result<EncodedUnion<wire::WasmStateScope>, Report<WireEncodeError>> {
    match scope {
        WasmStateResetScope::Unparametrized => {
            let table = wire::WasmUnparametrizedScope::create(
                encoder.fbb(),
                &wire::WasmUnparametrizedScopeArgs {},
            );
            Ok(EncodedUnion::new(
                wire::WasmStateScope::WasmUnparametrizedScope,
                table,
            ))
        }
        WasmStateResetScope::Branch(branch) => {
            let branch = encoder.fingerprint("WasmBranchScope.branch", branch.fingerprint())?;
            let table = wire::WasmBranchScope::create(
                encoder.fbb(),
                &wire::WasmBranchScopeArgs {
                    branch: Some(branch),
                },
            );
            Ok(EncodedUnion::new(
                wire::WasmStateScope::WasmBranchScope,
                table,
            ))
        }
        WasmStateResetScope::AllBranches => {
            let table = wire::WasmAllBranchesScope::create(
                encoder.fbb(),
                &wire::WasmAllBranchesScopeArgs {},
            );
            Ok(EncodedUnion::new(
                wire::WasmStateScope::WasmAllBranchesScope,
                table,
            ))
        }
    }
}

fn decode_scope(
    decoder: Decoder<'_>,
    reset: wire::WasmResetFacts<'_>,
) -> Result<WasmStateResetScope, Report<WireDecodeError>> {
    match reset.scope_type() {
        wire::WasmStateScope::WasmUnparametrizedScope => Ok(WasmStateResetScope::Unparametrized),
        wire::WasmStateScope::WasmBranchScope => {
            let scope = reset.scope_as_wasm_branch_scope().ok_or_else(|| {
                Report::new(WireDecodeError::MissingField {
                    field: "WasmResetFacts.scope",
                })
            })?;
            let branch = decoder.fingerprint("WasmBranchScope.branch", scope.branch())?;
            Ok(WasmStateResetScope::Branch(BranchKeyFingerprint::new(
                branch,
            )))
        }
        wire::WasmStateScope::WasmAllBranchesScope => Ok(WasmStateResetScope::AllBranches),
        unknown => Err(decoder.unknown_union("WasmResetFacts.scope", unknown.0)),
    }
}

fn encode_reset<'fbb>(
    reset: &WasmStateResetInspection,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmResetFacts<'fbb>>, Report<WireEncodeError>> {
    let request = encoder.text("WasmResetFacts.request", reset.reset.request().as_str())?;
    let scope = encode_scope(reset.reset.scope(), encoder)?;
    Ok(wire::WasmResetFacts::create(
        encoder.fbb(),
        &wire::WasmResetFactsArgs {
            request: Some(request),
            scope_type: scope.discriminant,
            scope: Some(scope.value),
            phase: Some(reset.reset.phase().into()),
            reason: Some(reset.reset.reason().into()),
            generation: u64::from(reset.generation),
            readiness: Some(reset.readiness.into()),
        },
    ))
}

fn decode_reset(
    decoder: Decoder<'_>,
    reset: wire::WasmResetFacts<'_>,
) -> Result<WasmStateResetInspection, Report<WireDecodeError>> {
    let request = decoder.text("WasmResetFacts.request", reset.request())?;
    let request = CommandExecutionReference::parse(request)
        .change_context(invalid_reference("WasmResetFacts.request"))?;
    let scope = decode_scope(decoder, reset)?;
    let phase: WasmStateResetPhase =
        decoder.required_enumeration("WasmResetFacts.phase", reset.phase())?;
    let reason = decoder.required_enumeration("WasmResetFacts.reason", reset.reason())?;
    let generation = WasmStateGeneration::try_from(reset.generation()).map_err(|error| {
        Report::new(error).change_context(invalid_generation("WasmResetFacts.generation"))
    })?;
    let readiness = decoder.required_enumeration("WasmResetFacts.readiness", reset.readiness())?;
    let mut decoded = WasmStateReset::publishing(request, scope, reason);
    match phase {
        WasmStateResetPhase::Publishing => {}
        WasmStateResetPhase::Ready => decoded.mark_ready(),
    }
    Ok(WasmStateResetInspection {
        reset: decoded,
        generation,
        readiness,
    })
}

fn encode_checkpoint_counts<'fbb>(
    counts: &WasmCheckpointCounts,
    encoder: &mut Encoder<'fbb>,
) -> WIPOffset<wire::WasmCheckpointCounts<'fbb>> {
    wire::WasmCheckpointCounts::create(
        encoder.fbb(),
        &wire::WasmCheckpointCountsArgs {
            total: wire_size(counts.total),
            empty: wire_size(counts.empty),
            awaiting_storage: wire_size(counts.awaiting_storage),
            awaiting_replicas: wire_size(counts.awaiting_replicas),
            failed: wire_size(counts.failed),
        },
    )
}

fn decode_checkpoint_counts(
    decoder: Decoder<'_>,
    counts: wire::WasmCheckpointCounts<'_>,
) -> Result<WasmCheckpointCounts, Report<WireDecodeError>> {
    Ok(WasmCheckpointCounts {
        total: decoder.size("WasmCheckpointCounts.total", counts.total())?,
        empty: decoder.size("WasmCheckpointCounts.empty", counts.empty())?,
        awaiting_storage: decoder.size(
            "WasmCheckpointCounts.awaiting_storage",
            counts.awaiting_storage(),
        )?,
        awaiting_replicas: decoder.size(
            "WasmCheckpointCounts.awaiting_replicas",
            counts.awaiting_replicas(),
        )?,
        failed: decoder.size("WasmCheckpointCounts.failed", counts.failed())?,
    })
}

fn encode_recovery_counts<'fbb>(
    counts: &WasmRecoveryCounts,
    encoder: &mut Encoder<'fbb>,
) -> WIPOffset<wire::WasmRecoveryCounts<'fbb>> {
    wire::WasmRecoveryCounts::create(
        encoder.fbb(),
        &wire::WasmRecoveryCountsArgs {
            attempted: wire_size(counts.attempted),
            recovered: wire_size(counts.recovered),
            failed: wire_size(counts.failed),
        },
    )
}

fn decode_recovery_counts(
    decoder: Decoder<'_>,
    counts: wire::WasmRecoveryCounts<'_>,
) -> Result<WasmRecoveryCounts, Report<WireDecodeError>> {
    Ok(WasmRecoveryCounts {
        attempted: decoder.size("WasmRecoveryCounts.attempted", counts.attempted())?,
        recovered: decoder.size("WasmRecoveryCounts.recovered", counts.recovered())?,
        failed: decoder.size("WasmRecoveryCounts.failed", counts.failed())?,
    })
}

/// The replica list of one entry or unit in the session schema.
type EncodedReplicas<'fbb> = WIPOffset<Vector<'fbb, ForwardsUOffset<wire::WasmReplicaFacts<'fbb>>>>;

fn encode_replicas<'fbb>(
    field: &'static str,
    replicas: &[WasmReplicaProgress],
    encoder: &mut Encoder<'fbb>,
) -> Result<EncodedReplicas<'fbb>, Report<WireEncodeError>> {
    encoder.table_vector(field, replicas, |replica, encoder| {
        let node = encoder.text("WasmReplicaFacts.node", replica.node.as_str())?;
        Ok(wire::WasmReplicaFacts::create(
            encoder.fbb(),
            &wire::WasmReplicaFactsArgs {
                node: Some(node),
                replicated_revision: replica.replicated_revision.map(NonZeroU64::get),
            },
        ))
    })
}

fn decode_replicas<'a>(
    decoder: Decoder<'_>,
    field: &'static str,
    replicas: Vector<'a, ForwardsUOffset<wire::WasmReplicaFacts<'a>>>,
) -> Result<Vec<WasmReplicaProgress>, Report<WireDecodeError>> {
    decoder.table_vector(field, replicas, |replica| {
        Ok(WasmReplicaProgress {
            node: decoder.name("WasmReplicaFacts.node", replica.node())?,
            replicated_revision: decode_revision(
                decoder,
                "WasmReplicaFacts.replicated_revision",
                replica.replicated_revision(),
            )?,
        })
    })
}

fn encode_progress<'fbb>(
    progress: &WasmStateProgress,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmProgressFacts<'fbb>>, Report<WireEncodeError>> {
    let replicas = encode_replicas("WasmProgressFacts.replicas", &progress.replicas, encoder)?;
    Ok(wire::WasmProgressFacts::create(
        encoder.fbb(),
        &wire::WasmProgressFactsArgs {
            published_revision: progress.published_revision.map(NonZeroU64::get),
            persisted_revision: progress.persisted_revision.map(NonZeroU64::get),
            replicas: Some(replicas),
        },
    ))
}

fn decode_progress(
    decoder: Decoder<'_>,
    progress: wire::WasmProgressFacts<'_>,
) -> Result<WasmStateProgress, Report<WireDecodeError>> {
    Ok(WasmStateProgress {
        published_revision: decode_revision(
            decoder,
            "WasmProgressFacts.published_revision",
            progress.published_revision(),
        )?,
        persisted_revision: decode_revision(
            decoder,
            "WasmProgressFacts.persisted_revision",
            progress.persisted_revision(),
        )?,
        replicas: decode_replicas(decoder, "WasmProgressFacts.replicas", progress.replicas())?,
    })
}

fn encode_checkpoint<'fbb>(
    checkpoint: &WasmCheckpointState,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmCheckpointFacts<'fbb>>, Report<WireEncodeError>> {
    let replicas = encode_replicas(
        "WasmCheckpointFacts.replicas",
        &checkpoint.replicas,
        encoder,
    )?;
    Ok(wire::WasmCheckpointFacts::create(
        encoder.fbb(),
        &wire::WasmCheckpointFactsArgs {
            generation: u64::from(checkpoint.generation),
            published_revision: checkpoint.published_revision.map(NonZeroU64::get),
            persisted_revision: checkpoint.persisted_revision.map(NonZeroU64::get),
            replicas: Some(replicas),
            latest_save_failed: checkpoint.latest_save_failed,
        },
    ))
}

fn decode_revision(
    decoder: Decoder<'_>,
    field: &'static str,
    revision: Option<u64>,
) -> Result<Option<NonZeroU64>, Report<WireDecodeError>> {
    match revision {
        Some(revision) => Ok(Some(decoder.non_zero(field, revision)?)),
        None => Ok(None),
    }
}

fn decode_checkpoint(
    decoder: Decoder<'_>,
    checkpoint: wire::WasmCheckpointFacts<'_>,
) -> Result<WasmCheckpointState, Report<WireDecodeError>> {
    let generation = WasmStateGeneration::try_from(checkpoint.generation()).map_err(|error| {
        Report::new(error).change_context(invalid_generation("WasmCheckpointFacts.generation"))
    })?;
    Ok(WasmCheckpointState {
        generation,
        published_revision: decode_revision(
            decoder,
            "WasmCheckpointFacts.published_revision",
            checkpoint.published_revision(),
        )?,
        persisted_revision: decode_revision(
            decoder,
            "WasmCheckpointFacts.persisted_revision",
            checkpoint.persisted_revision(),
        )?,
        replicas: decode_replicas(
            decoder,
            "WasmCheckpointFacts.replicas",
            checkpoint.replicas(),
        )?,
        latest_save_failed: checkpoint.latest_save_failed(),
    })
}

fn encode_recovery<'fbb>(
    recovery: &WasmRecoveryInspection,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmRecoveryFacts<'fbb>>, Report<WireEncodeError>> {
    let request = encoder.text("WasmRecoveryFacts.request", recovery.request.as_str())?;
    Ok(wire::WasmRecoveryFacts::create(
        encoder.fbb(),
        &wire::WasmRecoveryFactsArgs {
            generation: u64::from(recovery.generation),
            rejection: Some(recovery.rejection.into()),
            request: Some(request),
            outcome: Some(recovery.outcome.into()),
        },
    ))
}

fn decode_recovery(
    decoder: Decoder<'_>,
    recovery: wire::WasmRecoveryFacts<'_>,
) -> Result<WasmRecoveryInspection, Report<WireDecodeError>> {
    let generation = WasmStateGeneration::try_from(recovery.generation()).map_err(|error| {
        Report::new(error).change_context(invalid_generation("WasmRecoveryFacts.generation"))
    })?;
    let request = decoder.text("WasmRecoveryFacts.request", recovery.request())?;
    let request = CommandExecutionReference::parse(request)
        .change_context(invalid_reference("WasmRecoveryFacts.request"))?;
    Ok(WasmRecoveryInspection {
        generation,
        rejection: decoder
            .required_enumeration("WasmRecoveryFacts.rejection", recovery.rejection())?,
        request,
        outcome: decoder.required_enumeration("WasmRecoveryFacts.outcome", recovery.outcome())?,
    })
}

/// A guest section field as the row schema writes it: always sensitive.
fn guest_field(field: &WasmGuestStateField) -> SchemaField {
    SchemaField {
        name: field.name.clone(),
        ty: field.ty.clone(),
        optional: field.optional,
        sensitive: true,
    }
}

fn encode_section<'fbb>(
    section: &WasmGuestStateSection,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmGuestStateSection<'fbb>>, Report<WireEncodeError>> {
    let name = encoder.text("WasmGuestStateSection.name", section.name.as_str())?;
    let fields = encoder.table_vector(
        "WasmGuestStateSection.fields",
        &section.fields,
        |field, encoder| encode_field(&guest_field(field), encoder, GUEST_FIELD_DEPTH),
    )?;
    Ok(wire::WasmGuestStateSection::create(
        encoder.fbb(),
        &wire::WasmGuestStateSectionArgs {
            name: Some(name),
            fields: Some(fields),
            rows: wire_size(section.rows),
        },
    ))
}

fn decode_section(
    decoder: Decoder<'_>,
    section: wire::WasmGuestStateSection<'_>,
) -> Result<WasmGuestStateSection, Report<WireDecodeError>> {
    let name = decoder.name("WasmGuestStateSection.name", section.name())?;
    let fields =
        decoder.table_vector("WasmGuestStateSection.fields", section.fields(), |field| {
            let field = decode_field(decoder, field)?;
            if !field.sensitive {
                return Err(Report::new(WireDecodeError::InvalidValue {
                    field: "WasmGuestStateSection.fields",
                    kind: "sensitive guest section field",
                }));
            }
            Ok(WasmGuestStateField {
                name: field.name,
                ty: field.ty,
                optional: field.optional,
            })
        })?;
    Ok(WasmGuestStateSection {
        name,
        fields,
        rows: decoder.size("WasmGuestStateSection.rows", section.rows())?,
    })
}

fn encode_description<'fbb>(
    description: &WasmGuestStateDescription,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmGuestStateDescription<'fbb>>, Report<WireEncodeError>> {
    let render = match &description.render {
        WasmGuestStateRender::Described { sections } => {
            let sections = encoder.table_vector(
                "WasmGuestStateSections.sections",
                sections,
                |section, encoder| encode_section(section, encoder),
            )?;
            let table = wire::WasmGuestStateSections::create(
                encoder.fbb(),
                &wire::WasmGuestStateSectionsArgs {
                    sections: Some(sections),
                },
            );
            EncodedUnion::new(wire::WasmGuestStateRender::WasmGuestStateSections, table)
        }
        WasmGuestStateRender::Failed { stage, diagnostic } => {
            let diagnostic = encoder.text("WasmGuestStateRenderFailure.diagnostic", diagnostic)?;
            let table = wire::WasmGuestStateRenderFailure::create(
                encoder.fbb(),
                &wire::WasmGuestStateRenderFailureArgs {
                    stage: Some((*stage).into()),
                    diagnostic: Some(diagnostic),
                },
            );
            EncodedUnion::new(
                wire::WasmGuestStateRender::WasmGuestStateRenderFailure,
                table,
            )
        }
    };
    Ok(wire::WasmGuestStateDescription::create(
        encoder.fbb(),
        &wire::WasmGuestStateDescriptionArgs {
            generation: u64::from(description.generation),
            revision: description.revision.map(NonZeroU64::get),
            render_type: render.discriminant,
            render: Some(render.value),
        },
    ))
}

fn decode_description(
    decoder: Decoder<'_>,
    description: wire::WasmGuestStateDescription<'_>,
) -> Result<WasmGuestStateDescription, Report<WireDecodeError>> {
    let generation = WasmStateGeneration::try_from(description.generation()).map_err(|error| {
        Report::new(error)
            .change_context(invalid_generation("WasmGuestStateDescription.generation"))
    })?;
    let revision = decode_revision(
        decoder,
        "WasmGuestStateDescription.revision",
        description.revision(),
    )?;
    let missing_render = || {
        Report::new(WireDecodeError::MissingField {
            field: "WasmGuestStateDescription.render",
        })
    };
    let render = match description.render_type() {
        wire::WasmGuestStateRender::WasmGuestStateSections => {
            let described = description
                .render_as_wasm_guest_state_sections()
                .ok_or_else(missing_render)?;
            let sections = decoder.table_vector(
                "WasmGuestStateSections.sections",
                described.sections(),
                |section| decode_section(decoder, section),
            )?;
            WasmGuestStateRender::Described { sections }
        }
        wire::WasmGuestStateRender::WasmGuestStateRenderFailure => {
            let failure = description
                .render_as_wasm_guest_state_render_failure()
                .ok_or_else(missing_render)?;
            WasmGuestStateRender::Failed {
                stage: decoder
                    .required_enumeration("WasmGuestStateRenderFailure.stage", failure.stage())?,
                diagnostic: decoder.text(
                    "WasmGuestStateRenderFailure.diagnostic",
                    failure.diagnostic(),
                )?,
            }
        }
        unknown => {
            return Err(decoder.unknown_union("WasmGuestStateDescription.render", unknown.0));
        }
    };
    Ok(WasmGuestStateDescription {
        generation,
        revision,
        render,
    })
}

pub(super) fn encode_entry<'fbb>(
    entry: &WasmBranchStateInspection,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmBranchStateFacts<'fbb>>, Report<WireEncodeError>> {
    if !entry.has_state() || !entry.describes_its_checkpoint() {
        return Err(Report::new(WireEncodeError::InvalidValue {
            field: "WasmBranchStateFacts",
            kind: ENTRY_KIND,
        }));
    }
    let branch = match &entry.branch {
        Some(branch) => {
            Some(encoder.fingerprint("WasmBranchStateFacts.branch", branch.fingerprint())?)
        }
        None => None,
    };
    let checkpoint = match &entry.checkpoint {
        Some(checkpoint) => Some(encode_checkpoint(checkpoint, encoder)?),
        None => None,
    };
    let recovery = match &entry.recovery {
        Some(recovery) => Some(encode_recovery(recovery, encoder)?),
        None => None,
    };
    let description = match &entry.description {
        Some(description) => Some(encode_description(description, encoder)?),
        None => None,
    };
    Ok(wire::WasmBranchStateFacts::create(
        encoder.fbb(),
        &wire::WasmBranchStateFactsArgs {
            branch,
            checkpoint,
            recovery,
            description,
        },
    ))
}

pub(super) fn decode_entry(
    decoder: Decoder<'_>,
    entry: wire::WasmBranchStateFacts<'_>,
) -> Result<WasmBranchStateInspection, Report<WireDecodeError>> {
    let branch = match entry.branch() {
        Some(branch) => Some(BranchKeyFingerprint::new(
            decoder.fingerprint("WasmBranchStateFacts.branch", branch)?,
        )),
        None => None,
    };
    let checkpoint = match entry.checkpoint() {
        Some(checkpoint) => Some(decode_checkpoint(decoder, checkpoint)?),
        None => None,
    };
    let recovery = match entry.recovery() {
        Some(recovery) => Some(decode_recovery(decoder, recovery)?),
        None => None,
    };
    let description = match entry.description() {
        Some(description) => Some(decode_description(decoder, description)?),
        None => None,
    };
    let entry = WasmBranchStateInspection {
        branch,
        checkpoint,
        recovery,
        description,
    };
    if !entry.has_state() || !entry.describes_its_checkpoint() {
        return Err(Report::new(WireDecodeError::InvalidValue {
            field: "WasmBranchStateFacts",
            kind: ENTRY_KIND,
        }));
    }
    Ok(entry)
}

const ENTRY_KIND: &str =
    "a checkpoint or a recovery, with a guest-state description only beside a checkpoint";

pub(super) fn encode_unit<'fbb>(
    state: &WasmUnitStateInspection,
    encoder: &mut Encoder<'fbb>,
) -> Result<WIPOffset<wire::WasmUnitStateFacts<'fbb>>, Report<WireEncodeError>> {
    let reset = match &state.reset {
        Some(reset) => Some(encode_reset(reset, encoder)?),
        None => None,
    };
    let checkpoints = encode_checkpoint_counts(&state.checkpoints, encoder);
    let progress = encode_progress(&state.progress, encoder)?;
    let recoveries = encode_recovery_counts(&state.recoveries, encoder);
    Ok(wire::WasmUnitStateFacts::create(
        encoder.fbb(),
        &wire::WasmUnitStateFactsArgs {
            default_generation: u64::from(state.default_generation),
            reset,
            entries: wire_size(state.entries),
            checkpoints: Some(checkpoints),
            progress: Some(progress),
            recoveries: Some(recoveries),
        },
    ))
}

pub(super) fn decode_unit(
    decoder: Decoder<'_>,
    state: wire::WasmUnitStateFacts<'_>,
) -> Result<WasmUnitStateInspection, Report<WireDecodeError>> {
    let default_generation =
        WasmStateGeneration::try_from(state.default_generation()).map_err(|error| {
            Report::new(error)
                .change_context(invalid_generation("WasmUnitStateFacts.default_generation"))
        })?;
    let reset = match state.reset() {
        Some(reset) => Some(decode_reset(decoder, reset)?),
        None => None,
    };
    let entries = decoder.size("WasmUnitStateFacts.entries", state.entries())?;
    Ok(WasmUnitStateInspection {
        default_generation,
        reset,
        entries,
        checkpoints: decode_checkpoint_counts(decoder, state.checkpoints())?,
        progress: decode_progress(decoder, state.progress())?,
        recoveries: decode_recovery_counts(decoder, state.recoveries())?,
        branches: Vec::new(),
    })
}

/// The binding line a WASM state inspection prints after its complete counts.
pub(super) fn binding_line(binding: &WasmStateBinding) -> String {
    format!(
        "binding: resource={} version={} file={}",
        binding.resource.as_str(),
        binding.version,
        binding.file
    )
}

/// The lifetime, reset, recovery, checkpoint-count and revision lines of one unit's WASM guest
/// state, which `DESCRIBE WASM PROCESSOR` and the state inspection both print. The revision lines
/// read as those of `DESCRIBE INFERENCER` do.
pub fn wasm_unit_summary_lines(state: &WasmUnitStateInspection) -> Vec<String> {
    let mut lines = vec![format!(
        "state default generation: {}",
        state.default_generation
    )];
    if let Some(reset) = &state.reset {
        lines.push(format!(
            "state reset: {}, {}, generation {}",
            reset.reset.phase().as_ref(),
            reset.reset.scope().kind(),
            reset.generation
        ));
        lines.push(format!(
            "state reset reason: {}",
            reset.reset.reason().as_ref()
        ));
        lines.push(format!(
            "state reset readiness: {}",
            reset.readiness.as_ref()
        ));
        lines.push(format!(
            "state reset request: {}",
            reset.reset.request().as_str()
        ));
    }
    if !state.recoveries.is_empty() {
        lines.push(format!(
            "rejected state recoveries: attempted={} recovered={} failed={}",
            state.recoveries.attempted, state.recoveries.recovered, state.recoveries.failed
        ));
    }
    let counts = &state.checkpoints;
    lines.push(format!("state structures: {}", counts.total));
    lines.push(format!(
        "checkpoints awaiting local storage: {}",
        counts.awaiting_storage
    ));
    lines.push(format!(
        "checkpoints awaiting replicas: {}",
        counts.awaiting_replicas
    ));
    lines.push(format!("failed checkpoints: {}", counts.failed));
    let progress = &state.progress;
    lines.push(format!(
        "published revision: {}",
        unit_revision(progress.published_revision)
    ));
    lines.push(format!(
        "persisted revision: {}",
        unit_revision(progress.persisted_revision)
    ));
    for replica in &progress.replicas {
        lines.push(format!(
            "replica {} replicated revision: {}",
            replica.node.as_str(),
            unit_revision(replica.replicated_revision)
        ));
    }
    lines
}

/// A revision of a unit's lines, which name the revision they report, so an absent one reads as a
/// revision no branch can give.
fn unit_revision(value: Option<NonZeroU64>) -> String {
    match value {
        Some(revision) => revision.to_string(),
        None => "unavailable".to_string(),
    }
}

fn optional_revision(value: Option<NonZeroU64>) -> String {
    match value {
        Some(revision) => revision.to_string(),
        None => "none".to_string(),
    }
}

/// The revision each replica of a branch reported, in the schedule's replica order, or `-` without
/// replicas.
fn replicated_revisions(replicas: &[WasmReplicaProgress]) -> String {
    if replicas.is_empty() {
        return "-".to_string();
    }
    let mut text = String::new();
    for (index, replica) in replicas.iter().enumerate() {
        if index > 0 {
            text.push(',');
        }
        text.push_str(replica.node.as_str());
        text.push(':');
        text.push_str(&optional_revision(replica.replicated_revision));
    }
    text
}

/// One line per checkpoint and per recovery of the unit's returned branch entries.
pub(super) fn entry_lines(state: &WasmUnitStateInspection) -> Vec<String> {
    let mut lines = Vec::new();
    for entry in &state.branches {
        let branch = match &entry.branch {
            Some(fingerprint) => fingerprint.to_string(),
            None => "unparametrized".to_string(),
        };
        if let Some(checkpoint) = &entry.checkpoint {
            lines.push(format!(
                "checkpoint branch={branch} generation={} published_revision={} \
                 persisted_revision={} replicated_revisions={} latest_save_failed={}",
                checkpoint.generation,
                optional_revision(checkpoint.published_revision),
                optional_revision(checkpoint.persisted_revision),
                replicated_revisions(&checkpoint.replicas),
                checkpoint.latest_save_failed,
            ));
        }
        if let Some(recovery) = &entry.recovery {
            lines.push(format!(
                "rejected state recovery: branch={branch} generation={}, {}, {}",
                recovery.generation, recovery.rejection, recovery.outcome
            ));
        }
        if let Some(description) = &entry.description {
            push_description_lines(&mut lines, &branch, description);
        }
    }
    lines
}

/// Appends the guest-state line of one branch's description, then one line per section it
/// describes, to the entry's lines.
fn push_description_lines(
    lines: &mut Vec<String>,
    branch: &str,
    description: &WasmGuestStateDescription,
) {
    let restored = format!(
        "guest state branch={branch} generation={} revision={}",
        description.generation,
        optional_revision(description.revision),
    );
    match &description.render {
        WasmGuestStateRender::Described { sections } => {
            lines.push(format!(
                "{restored}: values withheld, guest state is always sensitive"
            ));
            for section in sections {
                lines.push(format!(
                    "guest section branch={branch} name={} rows={} fields={}",
                    section.name.as_str(),
                    section.rows,
                    guest_fields_text(&section.fields),
                ));
            }
        }
        WasmGuestStateRender::Failed { stage, diagnostic } => {
            lines.push(format!(
                "{restored}: render failed at {}: {diagnostic}",
                stage.as_ref()
            ));
        }
    }
}

/// A section's fields as `name TYPE`, with `OPTIONAL` after an optional field's type, in column
/// order.
fn guest_fields_text(fields: &[WasmGuestStateField]) -> String {
    let mut text = String::new();
    for (index, field) in fields.iter().enumerate() {
        if index > 0 {
            text.push_str(", ");
        }
        text.push_str(field.name.as_str());
        text.push(' ');
        text.push_str(&field.ty.to_string());
        if field.optional {
            text.push_str(" OPTIONAL");
        }
    }
    text
}

fn reset_phase_name(phase: WasmStateResetPhase) -> &'static str {
    match phase {
        WasmStateResetPhase::Publishing => "publishing",
        WasmStateResetPhase::Ready => "ready",
    }
}

fn reset_reason_name(reason: WasmStateResetReason) -> &'static str {
    match reason {
        WasmStateResetReason::Operator => "operator",
        WasmStateResetReason::Transaction => "transaction",
        WasmStateResetReason::Guest => "guest",
        WasmStateResetReason::RejectedSnapshot => "rejected_snapshot",
    }
}

fn reset_readiness_name(readiness: WasmStateResetReadiness) -> &'static str {
    match readiness {
        WasmStateResetReadiness::Resetting => "resetting",
        WasmStateResetReadiness::AwaitingUsableExecution => "awaiting_usable_execution",
        WasmStateResetReadiness::Ready => "ready",
    }
}

fn rejection_name(rejection: WasmSavedStateRejection) -> &'static str {
    match rejection {
        WasmSavedStateRejection::SnapshotEnvelope => "snapshot_envelope",
        WasmSavedStateRejection::ApplicationState => "application_state",
    }
}

fn render_stage_name(stage: WasmGuestStateRenderStage) -> &'static str {
    match stage {
        WasmGuestStateRenderStage::ModuleCompilation => "module_compilation",
        WasmGuestStateRenderStage::Instantiation => "instantiation",
        WasmGuestStateRenderStage::Initialization => "initialization",
        WasmGuestStateRenderStage::SnapshotEnvelopeDecoding => "snapshot_envelope_decoding",
        WasmGuestStateRenderStage::ApplicationStateRestoration => "application_state_restoration",
        WasmGuestStateRenderStage::StateRestore => "state_restore",
        WasmGuestStateRenderStage::StateDescription => "state_description",
    }
}

fn recovery_outcome_name(outcome: WasmStateRecoveryOutcome) -> &'static str {
    match outcome {
        WasmStateRecoveryOutcome::Attempted => "attempted",
        WasmStateRecoveryOutcome::Recovered => "recovered",
        WasmStateRecoveryOutcome::Failed => "failed",
    }
}

/// The JSON object of a pinned binding.
pub(super) struct BindingJson<'a>(pub(super) &'a WasmStateBinding);

impl Serialize for BindingJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(3))?;
        output.serialize_entry("resource", self.0.resource.as_str())?;
        output.serialize_entry("version", &self.0.version)?;
        output.serialize_entry("file", &self.0.file)?;
        output.end()
    }
}

struct ScopeJson<'a>(&'a WasmStateResetScope);

impl Serialize for ScopeJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(None)?;
        match self.0 {
            WasmStateResetScope::Unparametrized => {
                output.serialize_entry("kind", "unparametrized")?
            }
            WasmStateResetScope::Branch(branch) => {
                output.serialize_entry("kind", "branch")?;
                output.serialize_entry("branch", branch)?;
            }
            WasmStateResetScope::AllBranches => output.serialize_entry("kind", "all_branches")?,
        }
        output.end()
    }
}

struct ResetJson<'a>(&'a WasmStateResetInspection);

impl Serialize for ResetJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let reset = self.0;
        let mut output = serializer.serialize_map(Some(6))?;
        output.serialize_entry("request", reset.reset.request().as_str())?;
        output.serialize_entry("scope", &ScopeJson(reset.reset.scope()))?;
        output.serialize_entry("phase", reset_phase_name(reset.reset.phase()))?;
        output.serialize_entry("reason", reset_reason_name(reset.reset.reason()))?;
        output.serialize_entry("generation", &reset.generation)?;
        output.serialize_entry("readiness", reset_readiness_name(reset.readiness))?;
        output.end()
    }
}

struct ReplicaJson<'a>(&'a WasmReplicaProgress);

impl Serialize for ReplicaJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let replica = self.0;
        let mut output = serializer.serialize_map(Some(2))?;
        output.serialize_entry("node", replica.node.as_str())?;
        output.serialize_entry("replicated_revision", &replica.replicated_revision)?;
        output.end()
    }
}

struct ReplicasJson<'a>(&'a [WasmReplicaProgress]);

impl Serialize for ReplicasJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(ReplicaJson))
    }
}

struct CheckpointJson<'a>(&'a WasmCheckpointState);

impl Serialize for CheckpointJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let checkpoint = self.0;
        let mut output = serializer.serialize_map(Some(5))?;
        output.serialize_entry("generation", &checkpoint.generation)?;
        output.serialize_entry("published_revision", &checkpoint.published_revision)?;
        output.serialize_entry("persisted_revision", &checkpoint.persisted_revision)?;
        output.serialize_entry("replicas", &ReplicasJson(&checkpoint.replicas))?;
        output.serialize_entry("latest_save_failed", &checkpoint.latest_save_failed)?;
        output.end()
    }
}

struct RecoveryJson<'a>(&'a WasmRecoveryInspection);

impl Serialize for RecoveryJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let recovery = self.0;
        let mut output = serializer.serialize_map(Some(4))?;
        output.serialize_entry("generation", &recovery.generation)?;
        output.serialize_entry("rejection", rejection_name(recovery.rejection))?;
        output.serialize_entry("request", recovery.request.as_str())?;
        output.serialize_entry("outcome", recovery_outcome_name(recovery.outcome))?;
        output.end()
    }
}

/// One guest section field: its name, Plexus type and optionality, and `sensitive`, which is
/// always true because guest state is always sensitive.
struct GuestFieldJson<'a>(&'a WasmGuestStateField);

impl Serialize for GuestFieldJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let field = self.0;
        let mut output = serializer.serialize_map(Some(4))?;
        output.serialize_entry("name", field.name.as_str())?;
        output.serialize_entry("type", &field.ty.to_string())?;
        output.serialize_entry("optional", &field.optional)?;
        output.serialize_entry("sensitive", &true)?;
        output.end()
    }
}

struct GuestSectionJson<'a>(&'a WasmGuestStateSection);

impl Serialize for GuestSectionJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let section = self.0;
        let mut output = serializer.serialize_map(Some(3))?;
        output.serialize_entry("name", section.name.as_str())?;
        output.serialize_entry("rows", &section.rows)?;
        output.serialize_entry("fields", &GuestFieldsJson(&section.fields))?;
        output.end()
    }
}

struct GuestFieldsJson<'a>(&'a [WasmGuestStateField]);

impl Serialize for GuestFieldsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(GuestFieldJson))
    }
}

struct GuestSectionsJson<'a>(&'a [WasmGuestStateSection]);

impl Serialize for GuestSectionsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(GuestSectionJson))
    }
}

struct RenderFailureJson<'a> {
    stage: WasmGuestStateRenderStage,
    diagnostic: &'a str,
}

impl Serialize for RenderFailureJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(2))?;
        output.serialize_entry("stage", render_stage_name(self.stage))?;
        output.serialize_entry("diagnostic", self.diagnostic)?;
        output.end()
    }
}

/// A branch's guest-state description: the generation and revision its render restored, its
/// `outcome`, and the `sections` it described or the `failure` that ended it.
struct DescriptionJson<'a>(&'a WasmGuestStateDescription);

impl Serialize for DescriptionJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let description = self.0;
        let mut output = serializer.serialize_map(Some(4))?;
        output.serialize_entry("generation", &description.generation)?;
        output.serialize_entry("revision", &description.revision)?;
        match &description.render {
            WasmGuestStateRender::Described { sections } => {
                output.serialize_entry("outcome", "described")?;
                output.serialize_entry("sections", &GuestSectionsJson(sections))?;
            }
            WasmGuestStateRender::Failed { stage, diagnostic } => {
                output.serialize_entry("outcome", "failed")?;
                output.serialize_entry(
                    "failure",
                    &RenderFailureJson {
                        stage: *stage,
                        diagnostic,
                    },
                )?;
            }
        }
        output.end()
    }
}

pub(super) struct EntryJson<'a>(pub(super) &'a WasmBranchStateInspection);

impl Serialize for EntryJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let entry = self.0;
        let mut output = serializer.serialize_map(Some(4))?;
        output.serialize_entry("branch", &entry.branch)?;
        output.serialize_entry("checkpoint", &entry.checkpoint.as_ref().map(CheckpointJson))?;
        output.serialize_entry("recovery", &entry.recovery.as_ref().map(RecoveryJson))?;
        output.serialize_entry(
            "description",
            &entry.description.as_ref().map(DescriptionJson),
        )?;
        output.end()
    }
}

struct CheckpointCountsJson<'a>(&'a WasmCheckpointCounts);

impl Serialize for CheckpointCountsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let counts = self.0;
        let mut output = serializer.serialize_map(Some(5))?;
        output.serialize_entry("total", &counts.total)?;
        output.serialize_entry("empty", &counts.empty)?;
        output.serialize_entry("awaiting_storage", &counts.awaiting_storage)?;
        output.serialize_entry("awaiting_replicas", &counts.awaiting_replicas)?;
        output.serialize_entry("failed", &counts.failed)?;
        output.end()
    }
}

struct RecoveryCountsJson<'a>(&'a WasmRecoveryCounts);

impl Serialize for RecoveryCountsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let counts = self.0;
        let mut output = serializer.serialize_map(Some(3))?;
        output.serialize_entry("attempted", &counts.attempted)?;
        output.serialize_entry("recovered", &counts.recovered)?;
        output.serialize_entry("failed", &counts.failed)?;
        output.end()
    }
}

struct EntriesJson<'a>(&'a [WasmBranchStateInspection]);

impl Serialize for EntriesJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(EntryJson))
    }
}

/// The JSON object of one unit's WASM guest-state facts. The unit's own revisions stand beside its
/// counts, as an inferencer unit's do.
pub(super) struct UnitJson<'a>(pub(super) &'a WasmUnitStateInspection);

impl Serialize for UnitJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let state = self.0;
        let progress = &state.progress;
        let mut output = serializer.serialize_map(Some(9))?;
        output.serialize_entry("default_generation", &state.default_generation)?;
        output.serialize_entry("reset", &state.reset.as_ref().map(ResetJson))?;
        output.serialize_entry("entries", &state.entries)?;
        output.serialize_entry("checkpoints", &CheckpointCountsJson(&state.checkpoints))?;
        output.serialize_entry("published_revision", &progress.published_revision)?;
        output.serialize_entry("persisted_revision", &progress.persisted_revision)?;
        output.serialize_entry("replicas", &ReplicasJson(&progress.replicas))?;
        output.serialize_entry("recoveries", &RecoveryCountsJson(&state.recoveries))?;
        output.serialize_entry("branches", &EntriesJson(&state.branches))?;
        output.end()
    }
}

/// The `wasm` member of a serialized inspection unit; units without WASM facts omit it.
pub(super) fn serialize_unit<S: Serializer>(
    state: &Option<WasmUnitStateInspection>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match state {
        Some(state) => UnitJson(state).serialize(serializer),
        None => serializer.serialize_none(),
    }
}
