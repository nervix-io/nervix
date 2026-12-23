#!/usr/bin/env bash
set -euo pipefail

# Self-test of the missing-copy scenario: its option checks, the cordons it sets and lifts, the
# predicates that decide whether its preconditions hold, what it records of the copies the cluster
# owes, and its strict verdict over synthetic placements, rows and ledgers. The graph, its input, its
# installation and the verdict on rows and records are those of surviving-copy, whose own self-test
# checks them. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'missing-copy self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'missing-copy' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits missing-copy'
expect_setup_rejection 'missing-copy takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario missing-copy --image fixture --fault owner-crash
expect_setup_rejection 'missing-copy needs an owner and two nodes for its copies' 'missing-copy requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario missing-copy --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'missing-copy names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario missing-copy --image fixture \
    --expect-failure copies-missing,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

scenario=missing-copy
# shellcheck source=surviving-copy-fixture.sh
source "${chaos_dir}/tests/surviving-copy-fixture.sh"

# The owner is a follower. Both others, the leader among them, are named in name order whichever
# node leads.
status_of '(none)' >"${reply_file}"
missing_copy_choose_nodes "${tmp_dir}/nodes" || fail 'a leader with two followers did not give every node its part'
jq -e '. == {owner: "node-1", others: ["node-2", "node-3"], leader: "node-2"}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail "the parts of the nodes were not recorded: $(cat "${tmp_dir}/nodes.json")"
sed 's/^raft.current_leader: .*/raft.current_leader: node-3/' "${reply_file}" >"${tmp_dir}/other-leader.txt"
mv "${tmp_dir}/other-leader.txt" "${reply_file}"
missing_copy_choose_nodes "${tmp_dir}/nodes" || fail 'another leader did not give every node its part'
jq -e '. == {owner: "node-1", others: ["node-2", "node-3"], leader: "node-3"}' "${tmp_dir}/nodes.json" >/dev/null \
    || fail "the others are not in name order: $(cat "${tmp_dir}/nodes.json")"

# A cordon reaches each of the others and holds once the cluster lists exactly both, and it is
# lifted once the cluster lists none.
cordoned_nodes='node-2,node-3'
status_of '(none)' >"${reply_file}"
: >"${statements_file}"
missing_copy_set_cordons "${tmp_dir}" CORDON 'node-2,node-3'
[[ "$(cut -d' ' -f3- "${statements_file}" | sed 's/ $//' | paste -sd'|')" \
    == 'CORDON NODE node-2;|CORDON NODE node-3;|SHOW CLUSTER STATUS;' ]] \
    || fail "the cordons were not sent to both others and checked: $(cat "${statements_file}")"
if missing_copy_cordoned "${tmp_dir}/cordoned" '(none)'; then fail 'cordoned nodes count as none'; fi
cordoned_nodes=node-3
status_of '(none)' >"${reply_file}"
if missing_copy_cordoned "${tmp_dir}/cordoned" 'node-2,node-3'; then fail 'one cordoned node counts as both'; fi
cordoned_nodes='(none)'
status_of '(none)' >"${reply_file}"
: >"${statements_file}"
missing_copy_set_cordons "${tmp_dir}" UNCORDON '(none)'
[[ "$(cut -d' ' -f3- "${statements_file}" | sed 's/ $//' | paste -sd'|')" \
    == 'UNCORDON NODE node-2;|UNCORDON NODE node-3;|SHOW CLUSTER STATUS;' ]] \
    || fail "the cordons were not lifted from both others: $(cat "${statements_file}")"

# The judged domain starts without any copy. One copy of one unit leaves less to judge.
surviving_copy_domains=(chaos_copies)
status_of '(none)' chaos_copies node-1 - >"${reply_file}"
missing_copy_without_copies "${tmp_dir}/placement" || fail 'an owner without copies elsewhere was refused'
status_of '(none)' chaos_copies node-1 node-3 >"${reply_file}"
if missing_copy_without_copies "${tmp_dir}/placement"; then fail 'a domain with copies passes as one without'; fi
status_of '(none)' chaos_copies node-2 - >"${reply_file}"
if missing_copy_without_copies "${tmp_dir}/placement"; then fail 'a domain on another node passes as on the owner'; fi
status_of '(none)' >"${reply_file}"
if missing_copy_without_copies "${tmp_dir}/placement"; then fail 'a domain without units passes as one without copies'; fi

# The run records whether the owed copies came and goes on either way. The clock moves on by one
# second with each reading.
printf '0\n' >"${tmp_dir}/clock.txt"
epoch_ms() {
    local now=$(($(<"${tmp_dir}/clock.txt") + 1000))
    printf '%s\n' "${now}" | tee "${tmp_dir}/clock.txt"
}
surviving_copy_domains=(chaos_copies chaos_copies_control)
both=node-2,node-3
status_of '(none)' chaos_copies node-1 "${both}" chaos_copies_control node-1 "${both}" >"${reply_file}"
missing_copy_await_copies "${tmp_dir}"
jq -e '. == {in_place: true, waited_ms: 1000, bound_seconds: 60}' "${tmp_dir}/copies-awaited.json" >/dev/null \
    || fail "complete copies were not recorded: $(cat "${tmp_dir}/copies-awaited.json")"
status_of '(none)' chaos_copies node-1 - chaos_copies_control node-1 "${both}" >"${reply_file}"
missing_copy_await_copies "${tmp_dir}"
jq -e '. == {in_place: false, waited_ms: 1000, bound_seconds: 60}' "${tmp_dir}/copies-awaited.json" >/dev/null \
    || fail "missing copies were not recorded: $(cat "${tmp_dir}/copies-awaited.json")"

# The loss needs every unit on the owner, both copies of the control, and no lost node. What the
# judged domain lacks is for the verdict.
missing_copy_ready_for_loss "${tmp_dir}/placement" || fail 'missing copies of the judged domain stopped the run'
status_of '(none)' chaos_copies node-1 "${both}" chaos_copies_control node-1 node-3,node-2 >"${reply_file}"
missing_copy_ready_for_loss "${tmp_dir}/placement" || fail 'complete copies stopped the run'
status_of '(none)' chaos_copies node-1 "${both}" chaos_copies_control node-1 node-3 >"${reply_file}"
if missing_copy_ready_for_loss "${tmp_dir}/placement"; then fail 'a control that lacks a copy passed'; fi
status_of '(none)' chaos_copies node-2 - chaos_copies_control node-1 "${both}" >"${reply_file}"
if missing_copy_ready_for_loss "${tmp_dir}/placement"; then fail 'units on another node passed'; fi
status_of 'node-3 since 2026-12-23T00:00:00Z' chaos_copies node-1 - chaos_copies_control node-1 "${both}" >"${reply_file}"
if missing_copy_ready_for_loss "${tmp_dir}/placement"; then fail 'a node recorded lost passed'; fi
status_of '(none)' chaos_copies_control node-1 "${both}" >"${reply_file}"
if missing_copy_ready_for_loss "${tmp_dir}/placement"; then fail 'a domain without units passed'; fi

# --- The judgement -------------------------------------------------------------------------------

# The units of both domains with the copies JUDGED and CONTROL, as the run keeps them before the
# loss.
placement_of() {
    status_of '(none)' chaos_copies node-1 "$1" chaos_copies_control node-1 "$2" >"${reply_file}"
    surviving_copy_units "${tmp_dir}/before-loss" || fail 'the units before the loss could not be read'
}
verify_with_placement() {
    cp "${tmp_dir}/before-loss.json" "$1/placement-before-loss.json"
    missing_copy_verify "$1"
}
judge() {
    judge_run verify_with_placement "$@"
}
expect_symptoms() {
    local case_name="$1"
    local symptoms="$2"
    [[ "${outcome}" == judged ]] || fail "${case_name} was not judged: $(cat "${tmp_dir}/judge.txt")"
    jq -e --argjson symptoms "${symptoms}" '
        .scenario == "missing-copy" and .domain == "chaos_copies" and .verdict_file == "missing-copy/verdict.json"
        and .symptoms == $symptoms and .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)' \
        "${artifact_dir}/results/symptoms.json" >/dev/null \
        || fail "${case_name}: $(jq -c '{verdict, symptoms}' "${artifact_dir}/results/symptoms.json")"
    [[ "$(jq -s length "${recovery_findings_ledger}")" == "$(jq length <<<"${symptoms}")" ]] \
        || fail "${case_name}: the findings do not match the symptoms: $(cat "${recovery_findings_ledger}")"
}

placement_of node-3,node-2 "${both}"
judge "${tmp_dir}/saved.json" "${exact}" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a run with every copy, row and record' '[]'
jq -e '.copies == [{unit: "ingestor record_reader", asked: ["node-2", "node-3"], copies: ["node-2", "node-3"]},
        {unit: "relay copied_profiles", asked: ["node-2", "node-3"], copies: ["node-2", "node-3"]}]
    and .rows == [{branch: "alpha", saved_version: 3, shown_version: 3},
        {branch: "beta", saved_version: 3, shown_version: 3}]' "${artifact_dir}/results/symptoms.json" >/dev/null \
    || fail 'the verdict does not list the copies and the rows it judged'
jq -e '.verdict == "pass" and .domain == "chaos_copies_control" and .verdict_file == "missing-copy/control.json"' \
    "${artifact_dir}/missing-copy/control.json" >/dev/null || fail 'the control has no verdict of its own'

# Without any copy the recovery starts from nothing: no row is left, and every record is read again.
rows null null >"${tmp_dir}/no-rows.json"
{ sed -n '1,3p' "${exact}"; cat "${exact}"; } >"${tmp_dir}/read-again.ndjson"
placement_of - "${both}"
judge "${tmp_dir}/no-rows.json" "${tmp_dir}/read-again.ndjson" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a domain without copies' '[
    {"name": "copies-missing", "unit": "ingestor record_reader", "asked": ["node-2", "node-3"], "copies": []},
    {"name": "copies-missing", "unit": "relay copied_profiles", "asked": ["node-2", "node-3"], "copies": []},
    {"name": "saved-rows-lost", "branch": "alpha", "saved_version": 3, "shown_version": null},
    {"name": "saved-rows-lost", "branch": "beta", "saved_version": 3, "shown_version": null},
    {"name": "duplicate-records", "sources": [{"source": "records", "count": 3}]}]'
[[ "$(jq -sr '.[1, 2].message' "${recovery_findings_ledger}" | paste -sd'|')" \
    == 'copies-missing of relay copied_profiles: node-2 and node-3 can each keep a copy, and neither has one; see missing-copy/verdict.json|saved-rows-lost in branch alpha: version 3 was saved, and no row is shown; see missing-copy/verdict.json' ]] \
    || fail "the findings do not say what is missing: $(cat "${recovery_findings_ledger}")"

# One copy where two are promised is a symptom of its own, although nothing was lost, and a loss is
# one although both copies were there.
placement_of node-3 "${both}"
judge "${tmp_dir}/saved.json" "${exact}" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'one of two copies' '[
    {"name": "copies-missing", "unit": "ingestor record_reader", "asked": ["node-2", "node-3"], "copies": ["node-3"]},
    {"name": "copies-missing", "unit": "relay copied_profiles", "asked": ["node-2", "node-3"], "copies": ["node-3"]}]'
[[ "$(jq -sr '.[0].message' "${recovery_findings_ledger}")" \
    == 'copies-missing of ingestor record_reader: node-2 and node-3 can each keep a copy, and only node-3 has one; see missing-copy/verdict.json' ]] \
    || fail "the finding does not name the one copy: $(cat "${recovery_findings_ledger}")"
placement_of "${both}" "${both}"
judge "${tmp_dir}/saved.json" "${tmp_dir}/repeated.ndjson" "${tmp_dir}/saved.json" "${exact}"
expect_symptoms 'a record delivered twice in spite of both copies' \
    '[{"name": "duplicate-records", "sources": [{"source": "records", "count": 1}]}]'

# A control that lost or repeated anything, or lacked a copy, fails the run as a setup failure
# without any symptom, whatever the judged domain shows.
expect_setup_failure() {
    [[ "${outcome}" == setup ]] || fail "$1 did not fail the setup: $(cat "${tmp_dir}/judge.txt")"
    [[ ! -e "${artifact_dir}/results/symptoms.json" && ! -s "${recovery_findings_ledger}" ]] \
        || fail "$1: a run that judges nothing recorded a symptom"
}
placement_of - "${both}"
judge "${tmp_dir}/no-rows.json" "${tmp_dir}/read-again.ndjson" "${tmp_dir}/older.json" "${exact}"
expect_setup_failure 'a control that lost its rows'
judge "${tmp_dir}/saved.json" "${exact}" "${tmp_dir}/saved.json" "${tmp_dir}/repeated.ndjson"
expect_setup_failure 'a control that delivered a record twice'
placement_of - node-2
judge "${tmp_dir}/no-rows.json" "${tmp_dir}/read-again.ndjson" "${tmp_dir}/saved.json" "${exact}"
expect_setup_failure 'a control that lacked a copy'

printf 'missing-copy self-test passed\n'
