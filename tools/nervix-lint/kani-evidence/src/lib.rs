//! Typed Kani evidence reader, isolated from product crates.
//! Owns: validation of the verifier's completion and reachability report.
//! Depends on: the pinned Kani JSON schema and serde.
//! Must not know: Nervix runtime or compiler internals.

use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Evidence {
    pub schema_version: String,
    pub kani_commit: String,
    pub tools: Tools,
    pub target: String,
    pub run_state: String,
    pub outcome: Outcome,
    pub harness_selection: Selection,
    pub harnesses: Vec<Harness>,
    #[serde(flatten)]
    pub remaining: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Tools {
    pub rustc: String,
    pub cbmc: String,
    #[serde(flatten)]
    pub remaining: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Outcome {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verdict: Option<String>,
    #[serde(flatten)]
    pub remaining: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Selection {
    pub matched_count: usize,
    pub unmatched_filters: Vec<String>,
    #[serde(flatten)]
    pub remaining: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Harness {
    pub name: String,
    pub file: String,
    pub outcome: Outcome,
    pub resolved_solver: String,
    pub n_failed: usize,
    pub unsupported_constructs: Vec<UnsupportedConstruct>,
    pub checks: Properties,
    pub covers: Covers,
    #[serde(flatten)]
    pub remaining: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct UnsupportedConstruct {
    pub status: String,
    #[serde(flatten)]
    pub remaining: serde_json::Map<String, serde_json::Value>,
}

impl UnsupportedConstruct {
    fn ruled_out(&self) -> bool {
        // Kani checks whether an unsupported operation can run. SUCCESS means the guard
        // held for every input, and UNREACHABLE means the verifier ruled out the guard's path.
        matches!(self.status.as_str(), "SUCCESS" | "UNREACHABLE")
    }
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Properties {
    pub total: usize,
    pub success: usize,
    pub failure: Vec<serde_json::Value>,
    pub unreachable: Vec<String>,
    pub undetermined: Vec<serde_json::Value>,
    pub error: Vec<serde_json::Value>,
    pub unknown: Vec<serde_json::Value>,
    pub other: Vec<serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq)]
pub struct Covers {
    pub total: usize,
    pub satisfied: Vec<String>,
    pub unsatisfiable: Vec<serde_json::Value>,
    pub unreachable: Vec<serde_json::Value>,
    pub undetermined: Vec<serde_json::Value>,
    pub error: Vec<serde_json::Value>,
    pub unknown: Vec<serde_json::Value>,
    pub other: Vec<serde_json::Value>,
}

pub struct Expected<'a> {
    pub commit: &'a str,
    pub cbmc: &'a str,
    pub rustc: &'a str,
    pub target: &'a str,
    pub harness_name: &'a str,
    pub source: &'a str,
    pub solver: &'a str,
    pub witnesses: usize,
}

pub fn check(record: &Evidence, expected: &Expected<'_>) -> Result<(), &'static str> {
    check_identity(record, expected)?;
    check_selection(record)?;
    let harness = &record.harnesses[0];
    check_harness(harness, expected)?;
    check_assertions(&harness.checks)?;
    check_witnesses(&harness.covers, expected.witnesses)
}

fn check_identity(record: &Evidence, expected: &Expected<'_>) -> Result<(), &'static str> {
    if record.schema_version != "0.1.0"
        || record.kani_commit != expected.commit
        || !record.tools.cbmc.starts_with(expected.cbmc)
        || !record.tools.rustc.contains(expected.rustc)
        || record.target != expected.target
    {
        return Err("verifier identity differs from the inventory");
    }
    Ok(())
}

fn check_selection(record: &Evidence) -> Result<(), &'static str> {
    if record.run_state != "COMPLETE"
        || record.outcome.kind != "COMPLETED"
        || record.harness_selection.matched_count != 1
        || !record.harness_selection.unmatched_filters.is_empty()
        || record.harnesses.len() != 1
    {
        return Err("verifier run or harness selection is incomplete");
    }
    Ok(())
}

fn check_harness(h: &Harness, expected: &Expected<'_>) -> Result<(), &'static str> {
    if !h.name.ends_with(expected.harness_name)
        || h.file != expected.source
        || h.resolved_solver != expected.solver
        || h.outcome.kind != "COMPLETED"
        || h.outcome.verdict.as_deref() != Some("SUCCESS")
        || !h.outcome.remaining.is_empty()
        || h.n_failed != 0
    {
        return Err("the registered harness did not succeed");
    }
    if h.unsupported_constructs
        .iter()
        .any(|guard| !guard.ruled_out())
    {
        return Err("the proof failed to rule out an unsupported operation");
    }
    Ok(())
}

fn check_assertions(c: &Properties) -> Result<(), &'static str> {
    let accounted_for = c.success.checked_add(c.unreachable.len());
    if c.success == 0
        || accounted_for != Some(c.total)
        || !c.failure.is_empty()
        || !c.undetermined.is_empty()
        || !c.error.is_empty()
        || !c.unknown.is_empty()
        || !c.other.is_empty()
    {
        return Err("assertion evidence is incomplete");
    }
    Ok(())
}

fn check_witnesses(c: &Covers, witnesses: usize) -> Result<(), &'static str> {
    if c.total != witnesses
        || c.satisfied.len() != witnesses
        || !c.unsatisfiable.is_empty()
        || !c.unreachable.is_empty()
        || !c.undetermined.is_empty()
        || !c.error.is_empty()
        || !c.unknown.is_empty()
        || !c.other.is_empty()
    {
        return Err("required reachability witness is missing");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXPECTED: Expected<'_> = Expected {
        commit: "pin",
        cbmc: "6.11.0",
        rustc: "rustc",
        target: "x86_64-unknown-linux-gnu",
        harness_name: "proof",
        source: "proof.rs",
        solver: "cadical",
        witnesses: 1,
    };

    fn fixture() -> Evidence {
        let Ok(record) = serde_json::from_str(include_str!("fixture.json")) else {
            panic!("the evidence fixture must decode");
        };
        record
    }

    #[test]
    fn a_completed_proof_can_rule_out_unsupported_and_unreachable_code() {
        let mut record = fixture();
        assert_eq!(check(&record, &EXPECTED), Ok(()));
        record.harnesses[0].unsupported_constructs[0].status = "UNREACHABLE".into();
        assert_eq!(check(&record, &EXPECTED), Ok(()));
    }

    #[test]
    fn a_guard_must_prove_the_unsupported_operation_unreachable() {
        let mut record = fixture();
        for status in ["FAILURE", "UNDETERMINED", "ERROR", "UNKNOWN"] {
            record.harnesses[0].unsupported_constructs[0].status = status.into();
            assert!(check(&record, &EXPECTED).is_err(), "accepted {status}");
        }
    }

    #[test]
    fn a_complete_assertion_count_must_include_a_verified_assertion() {
        let mut record = fixture();
        record.harnesses[0].checks.total += 1;
        assert!(check(&record, &EXPECTED).is_err());

        let checks = &mut record.harnesses[0].checks;
        checks.total = checks.unreachable.len();
        checks.success = 0;
        assert!(check(&record, &EXPECTED).is_err());
    }

    #[test]
    fn an_unreachable_required_witness_fails_the_proof() {
        let mut record = fixture();
        let covers = &mut record.harnesses[0].covers;
        covers.satisfied.clear();
        covers.unreachable.push("witness".into());
        assert!(check(&record, &EXPECTED).is_err());
    }

    #[test]
    fn an_incomplete_run_fails_the_proof() {
        let mut record = fixture();
        record.run_state = "PARTIAL".into();
        assert!(check(&record, &EXPECTED).is_err());
    }

    #[test]
    fn a_failed_or_unverified_assertion_fails_the_proof() {
        let mut record = fixture();
        record.harnesses[0].checks.failure.push("assertion".into());
        assert!(check(&record, &EXPECTED).is_err());

        let checks = &mut record.harnesses[0].checks;
        checks.failure.clear();
        checks.undetermined.push("assertion".into());
        assert!(check(&record, &EXPECTED).is_err());
    }

    #[test]
    fn bolero_lossless_evidence_representation() {
        bolero::check!().with_type::<[u8; 16]>().for_each(|bytes| {
            let mut value: serde_json::Value = serde_json::from_str(include_str!("fixture.json"))
                .expect("current evidence fixture parses");
            value["kani_commit"] = format!("pin-{}-λ", bytes[0]).into();
            value["harnesses"][0]["name"] = format!("proof-{}-\\\"", bytes[1]).into();
            value["harnesses"][0]["checks"]["total"] = bytes[2].into();
            value["summary"]["total"] = bytes[3].into();
            let record: Evidence =
                serde_json::from_value(value.clone()).expect("current evidence decodes");
            let encoded = serde_json::to_value(&record).expect("typed evidence serializes");
            assert_eq!(value, encoded);
        });
    }

    #[test]
    fn bolero_malformed_evidence_is_rejected() {
        bolero::check!().with_type::<u8>().for_each(|choice| {
            let mut value: serde_json::Value = serde_json::from_str(include_str!("fixture.json"))
                .expect("current evidence fixture parses");
            let missing = [
                "schema_version",
                "kani_commit",
                "tools",
                "target",
                "run_state",
                "outcome",
                "harness_selection",
                "harnesses",
            ][usize::from(*choice) % 8];
            value
                .as_object_mut()
                .expect("object fixture")
                .remove(missing);
            assert!(serde_json::from_value::<Evidence>(value).is_err());
        });
    }
}
