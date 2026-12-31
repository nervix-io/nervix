//! Repository assertion harness, outside the product layer order.
//! Owns: the semantic fixture, diagnostic span and metadata assertions.
//! Depends on: evidence prepared by the canonical recipes and current source bytes.
//! Must not know: compiler/Cargo execution or host scheduling.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_ratchet::evidence::Ending;
use serde_json::Value;

#[path = "contracts/catalog.rs"]
mod catalog;

#[path = "contracts/audit.rs"]
mod audit;

struct Case {
    directory: PathBuf,
}

impl Case {
    fn new(name: &str) -> Self {
        Self::mode(name, "ordinary")
    }

    fn mode(name: &str, mode: &str) -> Self {
        let target = std::env::var_os("NERVIX_RATCHET_TARGET_DIR")
            .assured("the preparation recipe supplies the evidence root");
        let name = if mode == "ordinary" {
            name.to_owned()
        } else {
            format!("{name}-{mode}")
        };
        Self {
            directory: PathBuf::from(target)
                .join("typed-ratchet/contracts")
                .join(name),
        }
    }

    fn ending(&self) -> Ending {
        nervix_ratchet::io::read(&self.directory.join("ending.json"))
            .assured("the recipe prepared this fixture's ending")
    }
    fn stderr(&self) -> String {
        fs::read_to_string(self.directory.join("stderr"))
            .assured("the recipe retained the complete diagnostics")
    }

    fn allowed(&self) {
        assert!(self.ending().succeeded(), "{}", self.stderr());
    }

    fn refused(&self, diagnostic: &str) {
        assert!(
            !self.ending().succeeded(),
            "the refused fixture unexpectedly compiled"
        );
        assert!(
            self.stderr()
                .replace('-', "_")
                .contains(&diagnostic.replace('-', "_")),
            "{}",
            self.stderr()
        );
        assert!(
            !self.stderr().contains("panicked at"),
            "the fixture must fail by its expected diagnostic"
        );
    }

    fn diagnostics(&self, code: &str) -> Vec<Value> {
        let mut diagnostics = Vec::new();
        for line in self.stderr().lines() {
            if !line.starts_with('{') {
                continue;
            }
            let value: Value =
                serde_json::from_str(line).assured("a structured rustc diagnostic is valid JSON");
            if value["code"]["code"].as_str() == Some(code) {
                diagnostics.push(value);
            }
        }
        diagnostics
    }

    fn snippets(&self, code: &str) -> Vec<String> {
        let mut snippets = Vec::new();
        for diagnostic in self.diagnostics(code) {
            let spans = diagnostic["spans"]
                .as_array()
                .assured("a rustc diagnostic has its span array");
            let primary: Vec<_> = spans
                .iter()
                .filter(|span| span["is_primary"] == true)
                .collect();
            assert_eq!(primary.len(), 1);
            let span = primary[0];
            let path = PathBuf::from(
                span["file_name"]
                    .as_str()
                    .assured("the primary span names its source"),
            );
            let source = fs::read(path).assured("the compiler's authored source remains available");
            let start = usize::try_from(
                span["byte_start"]
                    .as_u64()
                    .assured("a span has its byte start"),
            )
            .assured("the source fits this host's address coordinate");
            let end = usize::try_from(span["byte_end"].as_u64().assured("a span has its byte end"))
                .assured("the source fits this host's address coordinate");
            assert!(end > start);
            snippets.push(
                String::from_utf8(source[start..end].to_vec())
                    .assured("the primary span contains whole UTF-8 tokens"),
            );
        }
        snippets.sort();
        snippets
    }
}

#[test]
fn allowed_controls_and_required_refusals_keep_their_exact_verdicts() {
    for name in catalog::ALLOWED {
        Case::new(name).allowed();
    }
    for refusal in catalog::REFUSED {
        Case::new(refusal.name).refused(refusal.diagnostic);
    }
}

#[test]
fn branch_inversions_point_to_each_resolved_collection_declaration() {
    let case = Case::new("branch_inversion");
    assert_eq!(
        case.snippets("nervix::branch_inversion"),
        [
            "BTreeSet<BranchKey>",
            "BTreeSet<BranchKey>",
            "BranchDirectory",
            "Lookup<BranchIncarnation, u32>",
            "Lookup<BranchSortKey, u32>",
            "Lookup<Option<BranchKeyWrapper>, u32>",
            "Lookup<u32, NodePart>",
            "Option<LinkedBranches>",
            "Vec<(BranchTask, PayloadRow)>",
            "Vec<(BranchTask, StoredPayload)>",
            "Vec<BranchTask>",
            "lifetime",
        ]
    );
    Case::new("branch_inversion_allowed").allowed();
}

#[test]
fn branch_inversion_expectations_require_one_existing_declaration() {
    let case = Case::new("branch_inversion_expectations");
    for diagnostic in [
        "Nervix exceptions require a reason-bearing expect",
        "expectation is unfulfilled",
        "covers 2 distinct operations",
        "unknown Nervix source annotation",
    ] {
        case.refused(diagnostic);
    }
    assert_eq!(
        case.snippets("nervix::branch_inversion"),
        ["BTreeMap<BranchKey, usize>"],
    );
}

#[test]
fn fixed_contract_diagnostics_keep_cardinality_and_primary_lines() {
    let case = Case::new("constant_invalid");
    case.refused("nervix::invalid_contract");
    let findings = case.diagnostics("nervix::invalid_contract");
    assert_eq!(findings.len(), 5);
    let mut lines = BTreeSet::new();
    for finding in findings {
        for span in finding["spans"]
            .as_array()
            .assured("the diagnostic has spans")
        {
            if span["is_primary"] == true {
                lines.insert(
                    span["line_start"]
                        .as_u64()
                        .assured("the primary line is present"),
                );
            }
        }
    }
    assert_eq!(lines, BTreeSet::from([3, 6, 9, 12, 13]));
}

#[test]
fn undeclared_timer_reports_the_resolved_operation_once() {
    let fixture = Case::new("timer_wait_unmarked");
    fixture.refused("nervix::undeclared_timer");
    assert_eq!(
        fixture.snippets("nervix::undeclared_timer"),
        [
            "nervix_lint_fixtures::time::sleep",
            "nervix_lint_fixtures::time::sleep",
            "pause",
            "pause",
            "pause",
            "timers::exported_sleep",
            "timers::exported_sleep",
        ]
    );
}

#[test]
fn caught_panics_are_diagnosed_at_the_resolved_operation_however_it_is_named() {
    for (name, snippets) in [
        ("panic_catch", &["std::panic::catch_unwind"][..]),
        ("panic_alias", &["contain"][..]),
        ("panic_qualified", &["::std::panic::catch_unwind"][..]),
        ("panic_callable", &["std::panic::resume_unwind"][..]),
        ("panic_future", &["catch_unwind"][..]),
        ("panic_recovery", &["is_panic"][..]),
        ("panic_rethrow", &["resume_unwind"][..]),
        ("panic_hook", &["std::panic::set_hook"][..]),
    ] {
        let fixture = Case::new(name);
        fixture.refused("nervix::caught_panic");
        assert_eq!(fixture.snippets("nervix::caught_panic"), snippets, "{name}");
    }
    let boundary = Case::new("panic_boundary_allowed");
    boundary.allowed();
    assert!(boundary.diagnostics("nervix::caught_panic").is_empty());
}

#[test]
fn timer_kinds_and_caller_contracts_are_narrow() {
    Case::new("timer_wait_allowed").allowed();
    Case::new("timer_wait_browser_allowed").allowed();
    Case::new("timer_wait_metadata_allowed").allowed();
    assert_eq!(
        Case::new("timer_wait_metadata_unmarked").snippets("nervix::undeclared_timer"),
        ["callee::delay"]
    );
    assert_eq!(
        Case::new("timer_wait_browser_unmarked").snippets("nervix::undeclared_timer"),
        ["set_timeout_with_str_and_timeout_and_unused_0"]
    );
    let invalid = Case::new("timer_wait_invalid");
    invalid.refused("nervix::invalid_contract");
    let diagnostics = invalid.diagnostics("nervix::invalid_contract");
    for message in [
        "timer requires one kind and a nonempty reason",
        "timer belongs on one operation or its binding",
        "duplicate timer source contract",
        "a source lint level cannot downgrade an undeclared timer",
    ] {
        assert!(
            diagnostics.iter().any(|diagnostic| {
                diagnostic["message"]
                    .as_str()
                    .is_some_and(|actual| actual.contains(message))
            }),
            "{message}: {}",
            invalid.stderr()
        );
    }
    Case::new("timer_wait_wide").refused("covers 2 distinct operations");
    Case::new("timer_wait_unused").refused("expectation is unfulfilled");
}

#[test]
fn duration_ratios_are_diagnosed_once_at_their_outermost_operation() {
    assert_eq!(
        Case::new("tunables_ratio_rejected").snippets("nervix::hidden_tunable"),
        [
            "*",
            "*",
            "/",
            "/",
            "/",
            "/=",
            "checked_div",
            "checked_mul",
            "div_f32",
            "mul_f64",
            "saturating_mul"
        ]
    );
}

#[test]
fn hidden_tunables_are_diagnosed_once_at_the_constant_name_or_the_policy_call() {
    assert_eq!(
        Case::new("tunables_rejected").snippets("nervix::hidden_tunable"),
        [
            "EVERY",
            "LIMIT",
            "MINIMUM",
            "SPLICED",
            "TIMEOUT",
            "WORKERS",
            "add_permits",
            "channel",
            "from_millis",
            "from_secs",
            "new",
            "with_capacity"
        ]
    );
    assert_eq!(
        Case::new("tunables_resolution").snippets("nervix::hidden_tunable"),
        ["CAPACITY", "TIMEOUT", "WORKERS"]
    );
    assert_eq!(
        Case::new("tunables_definitions").snippets("nervix::hidden_tunable"),
        ["CEILING", "MAXIMUM"]
    );
    assert_eq!(
        Case::new("tunables_invalid")
            .diagnostics("nervix::invalid_contract")
            .len(),
        2
    );
}

#[test]
fn arithmetic_combinator_and_invalid_contract_spans_keep_their_exact_operations() {
    assert_eq!(
        Case::new("api_arithmetic").snippets("nervix::clamped_arithmetic"),
        ["saturating_mul", "wrapping_add"]
    );
    assert_eq!(
        Case::new("api_combinator").snippets("nervix::combinator_control_flow"),
        [
            "Option::unwrap_or(Option::map(value, |item| item + 1), 0)",
            "value.map(|item| { let next = item + 1; next })"
        ]
    );
    assert_eq!(
        Case::new("api_invalid")
            .diagnostics("nervix::invalid_contract")
            .len(),
        2
    );
}

#[test]
fn informative_error_replacements_keep_every_primary_span() {
    let case = Case::new("error_replacement");
    case.refused("nervix::replaced_error");
    let snippets = case.snippets("nervix::replaced_error");
    assert_eq!(snippets.len(), 16);
    for snippet in snippets {
        assert!(
            [
                "map_err",
                "or_else",
                "unwrap_or_else",
                "Err(_)",
                "Ok(value)"
            ]
            .iter()
            .any(|token| snippet.contains(token)),
            "{snippet}"
        );
    }
}

#[test]
fn report_fields_are_diagnosed_at_the_whole_authored_value() {
    assert_eq!(
        Case::new("error_report_field").snippets("nervix::partial_report_field"),
        [
            "boxed",
            "current",
            "error",
            "failure",
            "self.held",
            "shared",
            "wrapped"
        ]
    );
}

#[test]
fn connector_implementations_are_refused_in_decisions() {
    Case::new("architecture_connector").allowed();
    Case::new("architecture_connector_allowed").allowed();
    let case = Case::new("architecture_connector_use");
    case.refused("nervix::connector_dependency");
    case.refused("nervix::invalid_contract");
    case.refused("expectation is unfulfilled");
    case.refused("covers 2 distinct operations");
    let snippets = case.snippets("nervix::connector_dependency");
    for expected in [
        "callee::Plan as Resolved",
        "callee::plan()",
        "pub Resolved",
        "extern crate callee as named_connector",
    ] {
        assert!(
            snippets.iter().any(|snippet| snippet.contains(expected)),
            "missing diagnostic for {expected}: {snippets:?}",
        );
    }
}

#[test]
fn connector_declarations_are_admitted_while_implementations_are_refused_in_inner_layers() {
    Case::new("architecture_connector_declaration").allowed();
    Case::new("architecture_connector_declaration_allowed").allowed();
    let refused = Case::new("architecture_connector_declaration_use_refused");
    refused.refused("nervix::connector_dependency");
    let snippets = refused.snippets("nervix::connector_dependency");
    for expected in [
        "callee::Plan as DriverPlan",
        "callee::plan()",
        "callee::Plan",
    ] {
        assert!(
            snippets.iter().any(|snippet| snippet.contains(expected)),
            "missing diagnostic for {expected}: {snippets:?}",
        );
    }
    let invalid = Case::new("architecture_connector_declaration_contract_invalid");
    invalid.refused("nervix::invalid_contract");
    let mut lines = BTreeSet::new();
    for finding in invalid.diagnostics("nervix::invalid_contract") {
        for span in finding["spans"]
            .as_array()
            .assured("the diagnostic has spans")
        {
            if span["is_primary"] == true {
                lines.insert(
                    span["line_start"]
                        .as_u64()
                        .assured("the primary line is present"),
                );
            }
        }
    }
    assert_eq!(lines, BTreeSet::from([4, 8, 12, 15]));
}

#[test]
fn undeclared_client_config_reads_are_refused_at_each_site_in_connector_implementations() {
    Case::new("architecture_client_config_read_allowed").allowed();
    let case = Case::new("architecture_client_config_read_refused");
    case.refused("nervix::undeclared_client_config_read");
    case.refused("expectation is unfulfilled");
    case.refused("covers 2 distinct operations");
    assert_eq!(
        case.snippets("nervix::undeclared_client_config_read"),
        [
            "$entry.key",
            "AliasKey::optional",
            "callee::Key { name: \"ad_hoc\" }",
            "callee::Key::TIMEOUT.as_defaulted(\"5\")",
            "callee::Key::optional",
            "entry.key",
            "entry.key",
            "key",
        ]
    );
}

#[test]
fn foreign_items_take_the_contract_of_their_actual_owning_module() {
    let case = Case::new("architecture_foreign_use");
    case.refused("nervix::parser_dependency");
    assert_eq!(
        case.snippets("nervix::parser_dependency"),
        [
            "callee::language::parse_foreign",
            "callee::language::parse_foreign()"
        ]
    );
    assert_eq!(
        case.snippets("nervix::lifecycle_call"),
        ["callee::installation::install_foreign()"]
    );
}

#[test]
fn undeclared_host_services_are_diagnosed_at_each_reach_and_across_metadata() {
    let case = Case::new("host_services_undeclared");
    case.refused("nervix::undeclared_host_service");
    assert_eq!(
        case.snippets("nervix::undeclared_host_service"),
        [
            "$host.dns()",
            "Handle::dns",
            "Handle::dns(host)",
            "Host::dns",
            "host.dns()",
            "host.dns()",
            "host.dns()",
            "host.executor()"
        ]
    );
    let foreign = Case::new("host_services_metadata_use");
    foreign.refused("nervix::undeclared_host_service");
    assert_eq!(
        foreign.snippets("nervix::undeclared_host_service"),
        ["host.dns()"]
    );
}

#[test]
fn host_service_contracts_are_refused_once_at_each_invalid_owner() {
    let case = Case::new("host_services_contract_invalid");
    case.refused("nervix::invalid_contract");
    let mut lines = BTreeSet::new();
    let findings = case.diagnostics("nervix::invalid_contract");
    assert_eq!(findings.len(), 10);
    for finding in findings {
        for span in finding["spans"]
            .as_array()
            .assured("the diagnostic has spans")
        {
            if span["is_primary"] == true {
                lines.insert(
                    span["line_start"]
                        .as_u64()
                        .assured("the primary line is present"),
                );
            }
        }
    }
    assert_eq!(lines, BTreeSet::from([5, 7, 9, 11, 13, 15, 17, 20, 23, 24]));
    assert!(
        case.diagnostics("nervix::undeclared_host_service")
            .is_empty(),
        "an invalid contract is refused as a contract, not as a reach"
    );
}

#[test]
fn metadata_aliases_and_source_moves_keep_their_contracts() {
    for (name, diagnostic) in [
        ("architecture_metadata_use", "nervix::model_in_data_plane"),
        (
            "error_replacement_metadata_rejected",
            "nervix::replaced_error",
        ),
        ("error_metadata_rejected", "nervix::bare_error_signature"),
        ("cross_crate_caller", "nervix::lifecycle_call"),
        ("changed_source_hot", "nervix::sync_acquisition"),
        ("changed_source_moved", "nervix::sync_acquisition"),
        ("changed_caller_refused", "nervix::lifecycle_call"),
    ] {
        Case::new(name).refused(diagnostic);
    }
    Case::new("architecture_metadata_use").refused("nervix::parser_dependency");
    assert!(
        Case::new("changed_source_moved")
            .stderr()
            .contains("relocated.rs")
    );
}

#[test]
fn explicit_warn_deny_and_forbidden_caps_keep_normal_lint_policy() {
    let warned = Case::new("recurring_warn");
    warned.allowed();
    let diagnostics = warned.diagnostics("nervix::sync_acquisition");
    assert!(!diagnostics.is_empty());
    assert!(
        diagnostics
            .iter()
            .all(|diagnostic| diagnostic["level"] == "warning")
    );
    Case::new("recurring_deny").refused("nervix::sync_acquisition");
    for name in ["recurring_allow", "warnings_allow", "cap_allow", "cap_warn"] {
        Case::new(name).refused("rejects lint caps and blanket allow");
    }
}
