//! Layer: engines and infrastructure.
//! - **Owns.** Decoding the current placement, unit and generation from a stored state key.
//! - **Depends on.** Typed state identity, key segment markers and validation errors.
//! - **Must not know.** Storage writes, checkpoint selection or graph decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use std::str::FromStr;

use super::*;

/// The placement a stored runtime-state key encodes: which state and lifetime it is, including the
/// schema fingerprint of schema-bound state, which model owns it, and the branch it belongs to.
pub(in crate::runtime) struct StoredPlacement {
    pub(in crate::runtime) state: RuntimeState,
    pub(in crate::runtime) kind: ModelKind,
    pub(in crate::runtime) identifier: ModelName,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) branch: Option<BranchKeyFingerprint>,
}

pub(super) fn stored_placement(
    key: &[u8],
) -> Result<StoredPlacement, Report<RuntimePersistenceError>> {
    let domain_end = key
        .iter()
        .position(|byte| *byte == 0)
        .ok_or_else(|| StoredStateIssue::KeyDomainSeparator.decode_failure())?;
    let state_offset = domain_end
        .checked_add(1)
        .verified("the separator position is an index into this key");
    let state_kind = key
        .get(state_offset)
        .copied()
        .and_then(RuntimeStateKind::from_repr);
    let Some(state_kind) = state_kind else {
        return Err(StoredStateIssue::KeyStateKind.decode_failure());
    };
    let separator = state_offset
        .checked_add(1)
        .verified("the state-kind byte position is an index into this key");
    if key.get(separator) != Some(&0) {
        return Err(StoredStateIssue::KeyStateKindSeparator.decode_failure());
    }
    let kind_start = separator
        .checked_add(1)
        .verified("the state-kind separator read above is inside this key");
    let kind_end = key
        .get(kind_start..)
        .and_then(|rest| rest.iter().position(|byte| *byte == 0));
    let kind_end = kind_end.and_then(|offset| kind_start.checked_add(offset));
    let Some(kind_end) = kind_end else {
        return Err(StoredStateIssue::KeyModelKindSeparator.decode_failure());
    };
    let kind = std::str::from_utf8(&key[kind_start..kind_end])
        .change_context(StoredStateIssue::KeyModelKind)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let kind = ModelKind::from_str(kind)
        .change_context(StoredStateIssue::KeyModelKind)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let identifier_start = kind_end
        .checked_add(1)
        .verified("the model-kind separator position is an index into this key");
    let identifier_end = key
        .get(identifier_start..)
        .and_then(|rest| rest.iter().position(|byte| *byte == 0));
    let identifier_end = identifier_end.and_then(|offset| identifier_start.checked_add(offset));
    let Some(identifier_end) = identifier_end else {
        return Err(StoredStateIssue::KeyIdentifierSeparator.decode_failure());
    };
    let identifier = std::str::from_utf8(&key[identifier_start..identifier_end])
        .change_context(StoredStateIssue::KeyIdentifier)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let identifier = ModelName::decode(identifier)
        .change_context(StoredStateIssue::KeyIdentifier)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let unit_start = identifier_end
        .checked_add(1)
        .verified("the identifier separator position is an index into this key");
    if key.get(unit_start) != Some(&STATE_UNIT_KEY_MARKER) {
        return Err(StoredStateIssue::KeyUnitMarker.decode_failure());
    }
    let tag = key.get(unit_start + 1).copied();
    let ordinal_bytes = match tag {
        Some(0 | 1) => 4,
        Some(2) => 8,
        _ => return Err(StoredStateIssue::KeyUnitInvalid.decode_failure()),
    };
    let unit_end = unit_start
        .checked_add(3 + ordinal_bytes)
        .verified("the checked unit segment fits an allocated key");
    let unit_segment = key
        .get(unit_start..unit_end)
        .ok_or_else(|| StoredStateIssue::KeyUnitTruncated.decode_failure())?;
    if unit_segment[2 + ordinal_bytes] != 0 {
        return Err(StoredStateIssue::KeyUnitSeparator.decode_failure());
    }
    let ordinal = &unit_segment[2..2 + ordinal_bytes];
    let unit = match tag {
        Some(0) if ordinal == [0; 4] => Unit::SINGLE,
        Some(1) => Unit::partition(u32::from_be_bytes(
            ordinal
                .try_into()
                .verified("a partition ordinal has four bytes"),
        )),
        Some(2) => Unit::try_instance(u64::from_be_bytes(
            ordinal
                .try_into()
                .verified("an instance ordinal has eight bytes"),
        ))
        .map_err(|cause| {
            Report::new(cause)
                .change_context(StoredStateIssue::KeyUnitInvalid)
                .change_context(RuntimePersistenceError::DecodeState)
        })?,
        _ => return Err(StoredStateIssue::KeyUnitInvalid.decode_failure()),
    };
    let lifetime_start = unit_end;
    let StoredRuntimeState {
        state,
        branch_start,
    } = stored_runtime_state(key, state_kind, lifetime_start)?;
    let branch = match key.get(branch_start) {
        Some(0) => {
            let scope_end = branch_start
                .checked_add(1)
                .verified("the branch flag read above is inside this key");
            if key.len() != scope_end {
                return Err(StoredStateIssue::KeyAfterUnparametrizedScope.decode_failure());
            }
            None
        }
        Some(1) => {
            let text_start = branch_start
                .checked_add(1)
                .verified("the branch flag read above is inside this key");
            let text = std::str::from_utf8(&key[text_start..])
                .change_context(StoredStateIssue::KeyBranchKey)
                .change_context(RuntimePersistenceError::DecodeState)?;
            Some(BranchKeyFingerprint::of_canonical_text(text))
        }
        _ => {
            return Err(StoredStateIssue::KeyBranchScope.decode_failure());
        }
    };
    Ok(StoredPlacement {
        state,
        kind,
        identifier,
        unit,
        branch,
    })
}

/// The runtime state a stored key names, and where the key's branch scope begins after it.
struct StoredRuntimeState {
    state: RuntimeState,
    branch_start: usize,
}

/// The runtime state of `kind` a key names from `start`: nothing more for state that depends on no
/// schema, the schema fingerprint of every other kind, and after it the generation of WASM guest
/// state.
fn stored_runtime_state(
    key: &[u8],
    kind: RuntimeStateKind,
    start: usize,
) -> Result<StoredRuntimeState, Report<RuntimePersistenceError>> {
    let stored = match kind {
        RuntimeStateKind::BranchAggregated => StoredRuntimeState {
            state: RuntimeState::BranchAggregated,
            branch_start: start,
        },
        RuntimeStateKind::KafkaOffset => StoredRuntimeState {
            state: RuntimeState::KafkaOffset,
            branch_start: start,
        },
        RuntimeStateKind::Inferencer => {
            let (schema, model_start) = stored_schema_fingerprint(key, start)?;
            let digest_start = model_start + 1;
            let end = digest_start + 32;
            if key.get(model_start) != Some(&STATE_MODEL_KEY_MARKER) || key.get(end) != Some(&0) {
                return Err(StoredStateIssue::KeyModelFingerprint.decode_failure());
            }
            let digest = key
                .get(digest_start..end)
                .ok_or_else(|| StoredStateIssue::KeyModelFingerprint.decode_failure())?;
            let digest = <[u8; 32]>::try_from(digest)
                .verified("the checked range contains exactly one model fingerprint");
            StoredRuntimeState {
                state: RuntimeState::Inferencer {
                    schema,
                    model: InferencerModelFingerprint::from_digest(digest),
                },
                branch_start: end + 1,
            }
        }
        RuntimeStateKind::Correlator => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::Correlator { schema },
                branch_start,
            }
        }
        RuntimeStateKind::Deduplicator => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::Deduplicator { schema },
                branch_start,
            }
        }
        RuntimeStateKind::MaterializedRelay => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::MaterializedRelay { schema },
                branch_start,
            }
        }
        RuntimeStateKind::WasmProcessor => {
            let (schema, generation_start) = stored_schema_fingerprint(key, start)?;
            let (generation, branch_start) = stored_state_generation(key, generation_start)?;
            StoredRuntimeState {
                state: RuntimeState::WasmProcessor { schema, generation },
                branch_start,
            }
        }
        RuntimeStateKind::WindowProcessor => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::WindowProcessor { schema },
                branch_start,
            }
        }
        RuntimeStateKind::BranchLru => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::BranchLru { schema },
                branch_start,
            }
        }
        RuntimeStateKind::Reorderer => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::Reorderer { schema },
                branch_start,
            }
        }
    };
    Ok(stored)
}

/// The schema fingerprint segment a key of schema-bound state carries at `start`, and where the
/// segment after it begins.
fn stored_schema_fingerprint(
    key: &[u8],
    start: usize,
) -> Result<(SchemaFingerprint, usize), Report<RuntimePersistenceError>> {
    if key.get(start) != Some(&STATE_SCHEMA_KEY_MARKER) {
        return Err(StoredStateIssue::KeySchemaFingerprint.decode_failure());
    }
    let fingerprint_start = start
        .checked_add(1)
        .verified("the schema marker read above is inside this key");
    let fingerprint_end = fingerprint_start
        .checked_add(32)
        .assured("a key index is below isize::MAX, so 32 more bytes stay within usize");
    let Some(fingerprint) = key.get(fingerprint_start..fingerprint_end) else {
        return Err(StoredStateIssue::KeySchemaFingerprintTruncated.decode_failure());
    };
    let fingerprint = <[u8; 32]>::try_from(fingerprint)
        .verified("the fingerprint slice above is exactly 32 bytes long");
    if key.get(fingerprint_end) != Some(&0) {
        return Err(StoredStateIssue::KeySchemaFingerprintSeparator.decode_failure());
    }
    let next = fingerprint_end
        .checked_add(1)
        .verified("the separator read above is inside this key");
    Ok((SchemaFingerprint::from_digest(fingerprint), next))
}

/// The generation segment a WASM guest state key carries at `start`, and where its branch scope
/// begins after it.
fn stored_state_generation(
    key: &[u8],
    start: usize,
) -> Result<(WasmStateGeneration, usize), Report<RuntimePersistenceError>> {
    if key.get(start) != Some(&STATE_GENERATION_KEY_MARKER) {
        return Err(StoredStateIssue::KeyStateGeneration.decode_failure());
    }
    let generation_start = start
        .checked_add(1)
        .verified("the generation marker read above is inside this key");
    let generation_end = generation_start
        .checked_add(8)
        .assured("a key index is below isize::MAX, so eight more bytes stay within usize");
    let Some(generation) = key.get(generation_start..generation_end) else {
        return Err(StoredStateIssue::KeyStateGenerationTruncated.decode_failure());
    };
    let generation = <[u8; 8]>::try_from(generation)
        .verified("the generation slice above is exactly eight bytes long");
    let generation = WasmStateGeneration::try_from(u64::from_be_bytes(generation))
        .change_context(StoredStateIssue::KeyStateGenerationInvalid)
        .change_context(RuntimePersistenceError::DecodeState)?;
    if key.get(generation_end) != Some(&0) {
        return Err(StoredStateIssue::KeyStateGenerationSeparator.decode_failure());
    }
    let branch_start = generation_end
        .checked_add(1)
        .verified("the generation separator read above is inside this key");
    Ok((generation, branch_start))
}
