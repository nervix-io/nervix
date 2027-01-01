#!/usr/bin/env bash
set -euo pipefail

# Self-test of the replaced-state scenario: its option checks, its record generator, the part it
# gives each node, the statements that place its graph and replace every state, the results it
# expects from the accepted readings, and its strict verdict over synthetic ledgers. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'replaced-state self-test failed: %s\n' "$*" >&2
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

grep -Fq 'replaced-state' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits replaced-state'
expect_setup_rejection 'replaced-state takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-state --image fixture --fault owner-crash
expect_setup_rejection "one node keeps no copy of another's state" 'replaced-state requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-state --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'replaced-state names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario replaced-state --image fixture \
    --expect-failure guest-results,change-unfinished

# --- The record generator ------------------------------------------------------------------------

steps=(first placed altered returned renewed completion)
for step in "${steps[@]}"; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-replaced-state.jq" \
        >"${tmp_dir}/${step}.ndjson"
    cat "${tmp_dir}/${step}.ndjson"
done >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {alpha: [range(1; 18)], beta: [range(1; 18)]}
    and (map(.event_id) | unique | length) == 34 and all(.value == .sequence)
    and .[0].event_id == "run-reading-alpha-1" and .[1].event_id == "run-reading-beta-1"
' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the steps do not send both branches their readings once, in order and in turn'
for step in first placed altered returned; do
    jq -e -s 'length == 6 and (last.sequence % 3) == 0' "${tmp_dir}/${step}.ndjson" >/dev/null \
        || fail "the ${step} step leaves a window open when a state is replaced"
done
jq -e -s 'map([.branch_name, .sequence]) == [["alpha", 13], ["beta", 13], ["alpha", 14], ["beta", 14]]' \
    "${tmp_dir}/renewed.ndjson" >/dev/null || fail 'the renewed step does not leave two readings in each window'
for step in "${steps[@]}"; do
    jq -e -s --arg step "${step}" 'all(has("note") == ($step == "altered"))' "${tmp_dir}/${step}.ndjson" \
        >/dev/null || fail "the ${step} step does not follow the schema it is sent under"
done

# --- The nodes' parts and the statements ---------------------------------------------------------

(
    # The rules read metrics, and the statements their answers, which the test writes in place of the
    # nodes'.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # Read by the failure lines of the sourced functions.
    # shellcheck disable=SC2034
    scenario=replaced-state
    node_names=(node-1 node-2 node-3)
    # shellcheck source=../replaced-state-scenario.sh
    source "${chaos_dir}/replaced-state-scenario.sh"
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
                    printf 'nervix_branches{domain="chaos_replaced_state",parametrizer="by_reading_key",physical_node_id="%s"} %s\n' \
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
    replaced_state_choose_nodes "${tmp_dir}"
    jq -e '. == {lost_node: "node-3", second_node: "node-1", steady_node: "node-2"}' \
        "${tmp_dir}/nodes.json" >/dev/null || fail 'the owner of the partition is not the steady node'
    [[ "${cli_host}" == nervix-2 ]] || fail 'the steady node does not answer the CLI'
    branches=()
    branch_saves_partition_owned "${tmp_dir}/metrics" \
        && fail 'a partition nobody owns passes for an owned one'
    branches=([nervix-1]=2 [nervix-3]=2)
    branch_saves_partition_owned "${tmp_dir}/metrics" \
        && fail 'a partition two nodes own passes for an owned one'

    # --- The graph nodes' places -----------------------------------------------------------------

    graph_nodes=(reverted_window rekeyed_deduplicator rebound_inferencer reset_guest)
    # Where each graph node runs and which nodes keep its copy, as "OWNER REPLICAS".
    declare -A places=()
    cli_command() {
        [[ "$1" == 'SHOW CLUSTER STATUS;' ]] || return 1
        local name
        printf '%s\n' 'schedule:' \
            '- domain=chaos_replaced_state kind=relay name=kept_input owner=node-2 replicas=-' \
            '- domain=chaos_baseline kind=window_processor name=reverted_window owner=node-2 replicas=-'
        for name in "${!places[@]}"; do
            printf -- '- domain=chaos_replaced_state kind=processor name=%s owner=%s replicas=%s transition_from=node-2\n' \
                "${name}" "${places[${name}]% *}" "${places[${name}]#* }"
        done
    }
    # Puts all four graph nodes on OWNER with their copies on REPLICAS.
    place_all() {
        local name
        for name in "${graph_nodes[@]}"; do
            places["${name}"]="$1 $2"
        done
    }
    place_all node-3 node-1
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-3 node-1 \
        || fail 'the graph nodes on their planned nodes are not seen there'
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-1 node-3 \
        && fail 'an owner and a replica that changed places pass'
    places[reset_guest]='node-3 -'
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-3 node-1 \
        && fail 'a graph node without a copy passes for a copied one'
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-3 \
        || fail 'the owner alone does not count when no replica is asked for'
    places[reset_guest]='node-3 node-1,node-2'
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-3 node-1 \
        && fail 'a copy on another node as well passes'
    places[reset_guest]='node-1 node-3'
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-3 \
        && fail 'a graph node that runs elsewhere passes'
    unset 'places[reset_guest]'
    replaced_state_nodes_on "${tmp_dir}/status.txt" node-3 node-1 \
        && fail 'a graph node the status does not list passes'

    # --- The resources ---------------------------------------------------------------------------

    statements="${tmp_dir}/statements.txt"
    # Takes a command of several statements only as a transaction, as the server does.
    run_cli() {
        [[ "$1" == chaos_replaced_state ]] || return 1
        (($(grep -c ';$' <<<"$2") == 1)) || [[ "$2" == 'BEGIN;'*'COMMIT;' ]] || return 1
        printf '%s\n' "$2" >>"${statements}"
    }
    # Answers an upload as the packaged CLI does, with the version it installs.
    compose() {
        local command="${*: -1}"
        printf '%s\n' "${command}" >>"${statements}"
        printf 'uploaded resource version %s\n' "$(grep -cFx -- "${command}" "${statements}")"
    }
    CHAOS_PASSWORD=unused
    replaced_state_dir="${tmp_dir}"
    : >"${statements}"
    replaced_state_upload_resources
    diff - "${statements}" <<'RESOURCES' || fail 'the domain does not get the resources its graph names'
CREATE RESOURCE running_model;
UPLOAD RESOURCE running_model VERSION '/chaos-resource';
UPLOAD RESOURCE running_model VERSION '/chaos-resource';
CREATE RESOURCE counter_guest;
UPLOAD RESOURCE counter_guest VERSION '/chaos-resource';
UPLOAD RESOURCE counter_guest VERSION '/chaos-resource';
RESOURCES
    for file in onnx/models/running_sum.onnx wasm/processors/branch-counter.wat; do
        cmp -s "${chaos_dir}/fixtures/${file}" "${tmp_dir}/fixtures/${file}" \
            || fail "the uploaded folder does not hold ${file}"
    done

    # --- The placement ---------------------------------------------------------------------------

    branches=([nervix-2]=2)
    place_all node-3 node-1
    : >"${statements}"
    replaced_state_place "${tmp_dir}"
    diff - "${statements}" <<'RELOCATIONS' || fail 'the graph is not placed as the scenario says'
RELOCATE INGESTOR readings_ack, RELAY reverted_input, RELAY kept_input, RELAY reverted_totals, RELAY rekeyed_readings, RELAY rebound_sums, RELAY chaos_counted, EMITTER reverted_totals_out, EMITTER rekeyed_readings_out, EMITTER rebound_sums_out, EMITTER chaos_counted_out ONTO NODE node-2 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR reverted_window, DEDUPLICATOR rekeyed_deduplicator, INFERENCER rebound_inferencer, WASM PROCESSOR reset_guest ONTO NODE node-1 IGNORE PREFERENCES;
RELOCATE WINDOW PROCESSOR reverted_window, DEDUPLICATOR rekeyed_deduplicator, INFERENCER rebound_inferencer, WASM PROCESSOR reset_guest ONTO NODE node-3 IGNORE PREFERENCES;
RELOCATIONS

    # --- The changes -----------------------------------------------------------------------------

    : >"${statements}"
    replaced_state_change_schema "${tmp_dir}" add 'ADD FIELD note STRING OPTIONAL'
    replaced_state_change_schema "${tmp_dir}" drop 'DROP FIELD note'
    replaced_state_replace "${tmp_dir}"
    diff - "${statements}" <<'CHANGES' || fail 'a state is not replaced as the scenario says'
BEGIN;
ALTER WIRE JSON SCHEMA reverted_reading_wire ADD FIELD note STRING OPTIONAL;
ALTER SCHEMA reverted_reading ADD FIELD note STRING OPTIONAL;
COMMIT;
BEGIN;
ALTER WIRE JSON SCHEMA reverted_reading_wire DROP FIELD note;
ALTER SCHEMA reverted_reading DROP FIELD note;
COMMIT;
ALTER DEDUPLICATOR rekeyed_deduplicator SET DEDUPLICATE ON SCHEMA reading_slot SET slot = input.sequence % 3;
REBIND RESOURCE running_model TO VERSION 2 FOR INFERENCER rebound_inferencer;
REBIND RESOURCE counter_guest TO VERSION 2 FOR WASM PROCESSOR reset_guest;
CHANGES
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

totals() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
totals <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected-totals.ndjson"
jq -e -s '
    map({branch_name, sequence, samples, total})
    == [("alpha", "beta") as $branch | range(3; 16; 3)
        | {branch_name: $branch, sequence: ., samples: 3, total: (3 * . - 3)}]
' "${tmp_dir}/expected-totals.ndjson" >/dev/null || fail 'the expected totals are not three readings at a time'
for step in first placed altered returned renewed; do
    cat "${tmp_dir}/${step}.ndjson"
done | totals | jq -e -s 'length == 8' >/dev/null || fail 'the steps before the loss do not make 8 totals'

jq -sc --slurpfile renewed "${tmp_dir}/renewed.ndjson" -f "${chaos_dir}/replaced-state-expected.jq" \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected-results.ndjson"
jq -e -s '
    def of($branch): map(select(.branch_name == $branch));
    all(("alpha", "beta") as $branch | of($branch);
        (map(select(has("score")) | .score[0])
            == [1, 3, 6, 10, 15, 21, 28, 36, 45, 55, 66, 78, 13, 27, 42, 58, 75])
        and (map(select(has("branch_count")) | [.sequence, .branch_count])
            == ([range(1; 13) | [., .]] + [range(13; 18) | [., . - 12]]))
        and (map(select((has("score") or has("branch_count")) | not) | .sequence) == [range(1; 16)]))
    and length == 98
    and (map(select(.sequence == 13 and .branch_name == "beta")) == [
        {event_id: "run-reading-beta-13", branch_name: "beta", sequence: 13, value: 13,
         dedup_key: "run-reading-beta-13", content: "run-reading-beta-13"},
        {event_id: "run-reading-beta-13", branch_name: "beta", sequence: 13, value: 13,
         dedup_key: "run-reading-beta-13", content: "run-reading-beta-13", branch_count: 1}])
' "${tmp_dir}/expected-results.ndjson" >/dev/null \
    || fail 'the readings do not call for the results of the two lives of each state'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED totals of the window and the RESULTS of the others.
verdict() {
    local observed="$1"
    local results="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected-totals.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n -L "${chaos_dir}" --slurpfile totals "${tmp_dir}/ledger.json" \
        --slurpfile lost "${tmp_dir}/lost.json" --slurpfile expected "${tmp_dir}/expected-results.ndjson" \
        --slurpfile observed "${results}" -f "${chaos_dir}/verify-replaced-state.jq"
}

# True when the verdict over the exact totals and the results the jq program CHANGE makes of the
# expected ones names SYMPTOM alone.
names_only() {
    local change="$1"
    local symptom="$2"
    jq -c "${change}" "${tmp_dir}/expected-results.ndjson" >"${tmp_dir}/changed-results.ndjson"
    cmp -s "${tmp_dir}/changed-results.ndjson" "${tmp_dir}/expected-results.ndjson" \
        && fail "the change ${change} changes nothing"
    verdict "${tmp_dir}/expected-totals.ndjson" "${tmp_dir}/changed-results.ndjson" \
        | jq -e --arg symptom "${symptom}" '.verdict == "fail" and (.symptoms | map(.name)) == [$symptom]' >/dev/null
}

verdict "${tmp_dir}/expected-totals.ndjson" "${tmp_dir}/expected-results.ndjson" | jq -e '
    . == {scenario: "replaced-state", verdict_file: "replaced-state/verdict.json", verdict: "pass", symptoms: []}
' >/dev/null || fail 'the exact ledgers did not pass'
# The three graph nodes write to one topic, so only the order within one of them and a branch counts.
jq -sc 'group_by(has("score"))[] | reverse | group_by(.branch_name) | reverse[] | reverse[]' \
    "${tmp_dir}/expected-results.ndjson" >"${tmp_dir}/interleaved.ndjson"
verdict "${tmp_dir}/expected-totals.ndjson" "${tmp_dir}/interleaved.ndjson" \
    | jq -e '.verdict == "pass"' >/dev/null || fail 'the order between graph nodes and branches counts'

# The second node took over without a copy, so each graph node started both branches from nothing.
jq -c 'select(.event_id | test("^run-reading-(alpha|beta)-1[34]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | totals >"${tmp_dir}/started-empty-totals.ndjson"
[[ "$(wc -l <"${tmp_dir}/started-empty-totals.ndjson")" -eq "$(wc -l <"${tmp_dir}/expected-totals.ndjson")" ]] \
    || fail 'a window that lost its readings does not complete with those of the completion step'
jq -c --slurpfile completion "${tmp_dir}/completion.ndjson" -n '
    (inputs | select(.sequence == null or .sequence <= 14)
            | select((.score[0] // 0) as $sum | [42, 58, 75] | index([$sum]) | not)),
    ($completion | group_by(.branch_name)[]
     | . as $readings
     | (foreach .[] as $reading (0; . + $reading.value; {branch_name: $reading.branch_name, score: [.]})),
       (foreach range(0; length) as $index (null; $readings[$index]
            | {event_id, branch_name, sequence, value, dedup_key: .event_id, content: .event_id};
            ., (.branch_count = $index + 1))))
' "${tmp_dir}/expected-results.ndjson" >"${tmp_dir}/started-empty.ndjson"
verdict "${tmp_dir}/started-empty-totals.ndjson" "${tmp_dir}/started-empty.ndjson" >"${tmp_dir}/verdict.json"
jq -e '
    ([1, 3, 6, 10, 15, 21, 28, 36, 45, 55, 66, 78, 13, 27]) as $sums
    | ([range(1; 13)] + [1, 2]) as $counts
    | .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-reading-alpha-13", "run-reading-beta-13",
                                           "run-reading-alpha-14", "run-reading-beta-14"]},
        {name: "deduplicator-results", branches: [("alpha", "beta") | {branch: .,
            expected: [range(1; 16)], observed: [range(1; 18)]}]},
        {name: "inferencer-results", branches: [("alpha", "beta") | {branch: .,
            expected: ($sums + [42, 58, 75]), observed: ($sums + [15, 31, 48])}]},
        {name: "guest-results", branches: [("alpha", "beta") | {branch: .,
            expected: ($counts + [3, 4, 5]), observed: ($counts + [1, 2, 3])}]}]
' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "states that started from nothing are not named as they are: $(cat "${tmp_dir}/verdict.json")"

# A window whose copy held one branch but not the other loses the other's readings alone.
jq -c 'select(.event_id | test("^run-reading-beta-1[34]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | totals >"${tmp_dir}/one-branch.ndjson"
verdict "${tmp_dir}/one-branch.ndjson" "${tmp_dir}/expected-results.ndjson" | jq -e '
    (.symptoms | map(.name)) == ["window-results", "readings-lost"]
    and .symptoms[1].readings == ["run-reading-beta-13", "run-reading-beta-14"]
' >/dev/null || fail 'a copy without one branch does not name the readings of that branch'
jq -c 'select(.event_id != "run-reading-beta-14")' "${tmp_dir}/accepted.ndjson" | totals >"${tmp_dir}/one-reading.ndjson"
verdict "${tmp_dir}/one-reading.ndjson" "${tmp_dir}/expected-results.ndjson" \
    | jq -e '.symptoms[1] == {name: "readings-lost", readings: ["run-reading-beta-14"]}' >/dev/null \
    || fail 'a single reading a window passed over is not named'
jq -c 'if .event_id == "run-reading-beta-3" then .total += 1 else . end' "${tmp_dir}/expected-totals.ndjson" \
    >"${tmp_dir}/changed-total.ndjson"
verdict "${tmp_dir}/changed-total.ndjson" "${tmp_dir}/expected-results.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a total that differs from its readings is not a window-results symptom'

names_only 'select((has("score") or has("branch_count") or .event_id != "run-reading-beta-15"))' \
    deduplicator-results || fail 'a reading the deduplicator held back is not named'
names_only 'if has("dedup_key") and (has("branch_count") | not) and .sequence == 2 then ., . else . end' \
    deduplicator-results || fail 'a reading the deduplicator passed twice is not named'
names_only 'if has("score") and .score == [42] then .score = [15] else . end' \
    inferencer-results || fail 'a sum that started again is not named'
names_only 'select(has("score") and .branch_name == "alpha" | not)' \
    inferencer-results || fail 'a branch without its sums is not named'
names_only 'if has("branch_count") and .sequence == 15 then .branch_count = 1 else . end' \
    guest-results || fail 'a count that started again is not named'
names_only 'if has("branch_count") and .sequence == 15 then .content = "another" else . end' \
    guest-results || fail 'a counted reading with another field is not named'
names_only 'select(has("branch_count") and .sequence == 17 | not)' \
    guest-results || fail 'a reading the guest never gave is not named'

printf 'replaced-state self-test passed\n'
