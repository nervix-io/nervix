//! Summary lines for `DESCRIBE WASM PROCESSOR` unit state facts.

use std::num::NonZeroU64;

use nervix_models::WasmUnitStateInspection;

/// The lifetime, reset, recovery, checkpoint-count and revision lines of one unit's WASM guest
/// state, which `DESCRIBE WASM PROCESSOR` prints. The revision lines read as those of
/// `DESCRIBE INFERENCER` do.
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
            reset.generation()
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
