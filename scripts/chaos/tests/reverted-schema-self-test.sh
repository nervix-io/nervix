#!/usr/bin/env bash
set -euo pipefail

# Self-test of the reverted-schema scenario: its option checks, its record generator, the part it
# gives each node, the two schema changes it makes, the results it expects from the accepted readings,
# the readings it names as lost, and its strict verdict over synthetic ledgers. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'reverted-schema self-test failed: %s\n' "$*" >&2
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

grep -Fq 'reverted-schema' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits reverted-schema'
expect_setup_rejection 'reverted-schema takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario reverted-schema --image fixture --fault owner-crash
expect_setup_rejection "one node keeps no copy of another's state" 'reverted-schema requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario reverted-schema --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'reverted-schema names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario reverted-schema --image fixture \
    --expect-failure readings-lost,change-unfinished

# --- The record generator ------------------------------------------------------------------------

steps=(first placed altered returned completion)
for step in "${steps[@]}"; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-reverted-schema.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {alpha: [range(1; 15)], beta: [range(1; 15)]}
    and (map(.event_id) | unique | length) == 28 and all(.value == .sequence)
    and .[0].event_id == "run-reverted-alpha-1" and .[1].event_id == "run-reverted-beta-1"
' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the steps do not send both branches their readings once, in order and in turn'
for step in first placed altered; do
    jq -e -s 'length == 6 and (last.sequence % 3) == 0' "${tmp_dir}/${step}.ndjson" >/dev/null \
        || fail "the ${step} step leaves a window open when the schema changes"
done
jq -e -s 'map([.branch_name, .sequence]) == [["alpha", 10], ["beta", 10], ["alpha", 11], ["beta", 11]]' \
    "${tmp_dir}/returned.ndjson" >/dev/null || fail 'the returned step does not leave two readings in each window'
for step in "${steps[@]}"; do
    jq -e -s --arg step "${step}" 'all(has("note") == ($step == "altered"))' "${tmp_dir}/${step}.ndjson" \
        >/dev/null || fail "the ${step} step does not follow the schema it is sent under"
done

# --- The nodes' parts and the schema changes -----------------------------------------------------

(
    # The rules read metrics, and the statements their answers, which the test writes in place of the
    # nodes'.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=reverted-schema
    node_names=(node-1 node-2 node-3)
    # shellcheck source=../reverted-schema-scenario.sh
    source "${chaos_dir}/reverted-schema-scenario.sh"
    # The live branches each node counts, by host. A baseline branch lives on every node.
    declare -A branches=()
    capture_all_metrics() {
        local dir="$1"
        mkdir -p "${dir}"
        local node host
        for node in "${node_names[@]}"; do
            host="nervix-${node#node-}"
            {
                printf 'nervix_branches{domain="chaos_baseline",parametrizer="chaos_branch",physical_node_id="%s"} 3\n' \
                    "${node}"
                if [[ -n "${branches[${host}]:-}" ]]; then
                    printf 'nervix_branches{domain="chaos_reverted",parametrizer="by_reverted_key",physical_node_id="%s"} %s\n' \
                        "${node}" "${branches[${host}]}"
                fi
            } >"${dir}/metrics-${host}.txt"
        done
    }
    phase() {
        :
    }
    wait_for() {
        shift 2
        "$@"
    }

    branches=([nervix-1]=0 [nervix-2]=2)
    cli_host=nervix-1
    reverted_schema_choose_nodes "${tmp_dir}"
    jq -e '. == {lost_node: "node-3", second_node: "node-1", steady_node: "node-2"}' \
        "${tmp_dir}/nodes.json" >/dev/null || fail 'the owner of the partition is not the steady node'
    [[ "${cli_host}" == nervix-2 ]] || fail 'the steady node does not answer the CLI'
    branches=()
    branch_saves_partition_owned "${tmp_dir}/metrics" "${tmp_dir}/owner.txt" \
        && fail 'a partition nobody owns passes for an owned one'
    branches=([nervix-1]=2 [nervix-3]=2)
    branch_saves_partition_owned "${tmp_dir}/metrics" "${tmp_dir}/owner.txt" \
        && fail 'a partition two nodes own passes for an owned one'

    # --- The window's nodes ----------------------------------------------------------------------

    statements="${tmp_dir}/statements.txt"
    run_cli() {
        [[ "$1" == chaos_reverted ]] || return 1
        printf '%s\n' "$2" >>"${statements}"
        printf '%s\n' 'window processor: reverted_window' "owner: ${described_owner}" \
            "replicas: ${described_replicas}"
    }
    # True when a description that names the first two arguments as the window's owner and replicas
    # satisfies the rule for the others.
    window_on() {
        described_owner="$1"
        described_replicas="$2"
        shift 2
        branch_saves_window_on "${tmp_dir}/window.txt" "$@"
    }
    window_on node-3 node-1 node-3 node-1 || fail 'the window on its planned nodes is not seen there'
    window_on node-1 - node-1 || fail 'the owner alone does not count when no replica is asked for'
    window_on node-1 node-3 node-3 node-1 && fail 'an owner and a replica that changed places pass'
    window_on node-3 - node-3 node-1 && fail 'a window without a copy passes for a copied one'
    window_on node-3 'node-1, node-2' node-3 node-1 && fail 'a copy on another node as well passes'

    # --- The placement ---------------------------------------------------------------------------

    branches=([nervix-2]=2)
    described_owner=node-3
    described_replicas=node-1
    : >"${statements}"
    reverted_schema_place "${tmp_dir}"
    grep '^RELOCATE ' "${statements}" >"${tmp_dir}/relocations.txt"
    diff - "${tmp_dir}/relocations.txt" <<'RELOCATIONS' || fail 'the graph is not placed as the scenario says'
RELOCATE INGESTOR reverted_ack, RELAY reverted_input, RELAY reverted_totals, EMITTER reverted_totals_out ONTO NODE node-2 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR reverted_window ONTO NODE node-1 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR reverted_window ONTO NODE node-3 IGNORE PREFERENCES;
RELOCATIONS

    # --- The schema changes ----------------------------------------------------------------------

    : >"${statements}"
    reverted_schema_change "${tmp_dir}" add 'ADD FIELD note STRING OPTIONAL'
    reverted_schema_change "${tmp_dir}" drop 'DROP FIELD note'
    diff - "${statements}" <<'CHANGES' || fail 'a schema change does not alter both schemas in one transaction'
BEGIN;
ALTER WIRE JSON SCHEMA reverted_reading_wire ADD FIELD note STRING OPTIONAL;
ALTER SCHEMA reverted_reading ADD FIELD note STRING OPTIONAL;
COMMIT;
BEGIN;
ALTER WIRE JSON SCHEMA reverted_reading_wire DROP FIELD note;
ALTER SCHEMA reverted_reading DROP FIELD note;
COMMIT;
CHANGES
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    map({branch_name, sequence, samples, total})
    == [("alpha", "beta") as $branch | range(3; 13; 3)
        | {branch_name: $branch, sequence: ., samples: 3, total: (3 * . - 3)}]
' "${tmp_dir}/expected.ndjson" >/dev/null || fail 'the expected results are not three readings at a time'
for step in first placed altered returned; do
    cat "${tmp_dir}/${step}.ndjson"
done | results | jq -e -s 'length == 6' >/dev/null || fail 'the steps before the loss do not make 6 results'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED results.
verdict() {
    local observed="$1"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n --arg scenario reverted-schema --slurpfile totals "${tmp_dir}/ledger.json" \
        --slurpfile lost "${tmp_dir}/lost.json" -f "${chaos_dir}/verify-window-readings.jq"
}

verdict "${tmp_dir}/expected.ndjson" | jq -e '
    . == {scenario: "reverted-schema", verdict_file: "reverted-schema/verdict.json", verdict: "pass", symptoms: []}
' >/dev/null || fail 'the exact ledger did not pass'

# The second node took over without a copy and went on without the readings of the returned step.
jq -c 'select(.event_id | test("^run-reverted-(alpha|beta)-1[01]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/started-empty.ndjson"
[[ "$(wc -l <"${tmp_dir}/started-empty.ndjson")" -eq "$(wc -l <"${tmp_dir}/expected.ndjson")" ]] \
    || fail 'a window that lost its readings does not complete with those of the completion step'
verdict "${tmp_dir}/started-empty.ndjson" | jq -e '
    .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-reverted-alpha-10", "run-reverted-beta-10",
                                           "run-reverted-alpha-11", "run-reverted-beta-11"]}]
' >/dev/null || fail 'the lost readings are not named by window-results and readings-lost'

# A copy that holds one branch's window but not the other's loses the other's readings alone.
jq -c 'select(.event_id | test("^run-reverted-beta-1[01]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/one-branch.ndjson"
verdict "${tmp_dir}/one-branch.ndjson" | jq -e '
    .symptoms[1] == {name: "readings-lost", readings: ["run-reverted-beta-10", "run-reverted-beta-11"]}
' >/dev/null || fail 'a copy without one branch does not name the readings of that branch'

# A result that never came is missing, but no reading was passed over.
jq -c 'select(.event_id != "run-reverted-beta-12")' "${tmp_dir}/expected.ndjson" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a missing last result is not a window-results symptom'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result produced twice is not a window-results symptom'

jq -c 'if .event_id == "run-reverted-beta-3" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

printf 'reverted-schema self-test passed\n'
